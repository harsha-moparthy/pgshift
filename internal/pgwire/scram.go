package pgwire

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// SCRAM-SHA-256 (RFC 5802, RFC 7677) as PostgreSQL uses it.
//
// The mechanism is a mutual proof: the client proves it knows the password
// without sending it, and the server proves the same in its final message. Both
// halves are implemented here, including the verification of the server's
// signature — which is the half that is easy to skip because the connection
// works perfectly without it.
//
// Skipping it means the client will authenticate happily against a server that
// cannot possibly know the password: an attacker who intercepts the connection
// can replay any server-first message, send an arbitrary server-final, and the
// client proceeds to execute DDL against them. It is the step that turns SCRAM
// from "the password did not cross the wire" into "and the peer is who it
// claims", so [scramClient.final] treats a mismatched ServerSignature as a
// hard authentication failure and the constant-time compare is not decorative.

const scramSHA256 = "SCRAM-SHA-256"

// scramClient holds one SCRAM conversation. Single use: the nonce must never be
// reused across exchanges, so there is no Reset.
type scramClient struct {
	password    string
	clientNonce string
	// firstBare is client-first-message without the GS2 header, retained because
	// it is one of the three components of the auth message the proof is
	// computed over.
	firstBare string
	// serverSignature is computed during final() and compared against what the
	// server sends in its server-final message.
	serverSignature []byte
}

func newSCRAMClient(password string) (*scramClient, error) {
	// 18 random bytes -> 24 base64 chars. RFC 5802 requires the nonce be
	// unpredictable; sourcing it from crypto/rand rather than math/rand is what
	// stops a replayed server-first message from being usable against a
	// predictable client.
	var raw [18]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("pgwire: scram nonce: %w", err)
	}
	return &scramClient{
		password:    password,
		clientNonce: base64.StdEncoding.EncodeToString(raw[:]),
	}, nil
}

// first returns the client-first-message.
//
// "n,," is the GS2 header: no channel binding, no authzid. The username field is
// deliberately empty ("n=") because PostgreSQL takes the user from the startup
// packet and ignores this field entirely; sending it here would additionally
// require SASLprep normalisation of the name for no effect on the outcome.
func (c *scramClient) first() string {
	c.firstBare = "n=,r=" + c.clientNonce
	return "n,," + c.firstBare
}

// serverFirst is the parsed server-first-message.
type serverFirst struct {
	nonce      string
	salt       []byte
	iterations int
}

func parseServerFirst(s string) (serverFirst, error) {
	var sf serverFirst
	var haveNonce, haveSalt, haveIter bool
	for _, part := range strings.Split(s, ",") {
		if len(part) < 2 || part[1] != '=' {
			// RFC 5802 reserves m= for extensions a client must fail on if it
			// does not understand them; anything else unparseable is malformed.
			return sf, fmt.Errorf("pgwire: scram: malformed server-first attribute %q", part)
		}
		val := part[2:]
		switch part[0] {
		case 'r':
			sf.nonce, haveNonce = val, true
		case 's':
			salt, err := base64.StdEncoding.DecodeString(val)
			if err != nil {
				return sf, fmt.Errorf("pgwire: scram: bad salt encoding: %w", err)
			}
			sf.salt, haveSalt = salt, true
		case 'i':
			n, err := strconv.Atoi(val)
			if err != nil {
				return sf, fmt.Errorf("pgwire: scram: bad iteration count %q: %w", val, err)
			}
			sf.iterations, haveIter = n, true
		case 'm':
			return sf, fmt.Errorf("pgwire: scram: server requires unsupported extension %q", val)
		}
	}
	if !haveNonce || !haveSalt || !haveIter {
		return sf, errors.New("pgwire: scram: server-first missing nonce, salt or iteration count")
	}
	// A server that asks for very few iterations is either misconfigured or
	// stripping work to make an offline attack on the stored verifier cheap.
	// Postgres's own default is 4096, which RFC 7677 states as the minimum.
	if sf.iterations < 4096 {
		return sf, fmt.Errorf("pgwire: scram: server iteration count %d below the RFC 7677 minimum of 4096",
			sf.iterations)
	}
	// And an absurdly high count is a denial of service pointed at the client:
	// PBKDF2 work is linear in iterations and paid on this side.
	if sf.iterations > 1_000_000 {
		return sf, fmt.Errorf("pgwire: scram: server iteration count %d implausibly high", sf.iterations)
	}
	if !strings.HasPrefix(sf.nonce, "") || len(sf.nonce) == 0 {
		return sf, errors.New("pgwire: scram: empty server nonce")
	}
	return sf, nil
}

// final consumes the server-first-message and returns the client-final-message.
func (c *scramClient) final(serverFirstMsg string) (string, error) {
	sf, err := parseServerFirst(serverFirstMsg)
	if err != nil {
		return "", err
	}
	// The server nonce must start with the client's own. Without this check a
	// man-in-the-middle can replay a server-first captured from an earlier
	// exchange, and the client would compute a proof over a nonce it did not
	// contribute to — which is exactly the replay the nonce exists to prevent.
	if !strings.HasPrefix(sf.nonce, c.clientNonce) {
		return "", errors.New("pgwire: scram: server nonce does not extend the client nonce (replay?)")
	}
	if len(sf.nonce) == len(c.clientNonce) {
		return "", errors.New("pgwire: scram: server contributed no nonce of its own")
	}

	// SaltedPassword := Hi(Normalize(password), salt, i)
	saltedPassword, err := pbkdf2.Key(sha256.New, saslPrep(c.password), sf.salt, sf.iterations, sha256.Size)
	if err != nil {
		return "", fmt.Errorf("pgwire: scram: pbkdf2: %w", err)
	}

	clientKey := hmacSHA256(saltedPassword, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)

	// channel-binding-data is empty for "n,,": c= carries base64("n,,").
	channelBinding := base64.StdEncoding.EncodeToString([]byte("n,,"))
	finalWithoutProof := "c=" + channelBinding + ",r=" + sf.nonce

	authMessage := c.firstBare + "," + serverFirstMsg + "," + finalWithoutProof
	clientSignature := hmacSHA256(storedKey[:], []byte(authMessage))

	clientProof := make([]byte, len(clientKey))
	for i := range clientKey {
		clientProof[i] = clientKey[i] ^ clientSignature[i]
	}

	// Retained for the mutual half: the server proves knowledge of the same
	// salted password by signing the identical auth message with its own key.
	serverKey := hmacSHA256(saltedPassword, []byte("Server Key"))
	c.serverSignature = hmacSHA256(serverKey, []byte(authMessage))

	return finalWithoutProof + ",p=" + base64.StdEncoding.EncodeToString(clientProof), nil
}

// verify checks the server-final-message.
//
// This is the step whose omission is invisible: authentication succeeds either
// way, because the server has already accepted the client's proof by the time it
// sends this. What it buys is the other direction — evidence that the peer knows
// the password too, and is therefore the server and not something sitting in
// front of it. A migrator that skipped it could be persuaded to run DDL against
// an impostor.
func (c *scramClient) verify(serverFinal string) error {
	if c.serverSignature == nil {
		return errors.New("pgwire: scram: server-final arrived before client-final was sent")
	}
	var vRaw string
	for _, part := range strings.Split(serverFinal, ",") {
		if len(part) < 2 || part[1] != '=' {
			continue
		}
		switch part[0] {
		case 'v':
			vRaw = part[2:]
		case 'e':
			// The server can report a SASL-level error here instead of a
			// verifier. Surfacing its text is more useful than a generic
			// mismatch, since "invalid-proof" means a wrong password while
			// other values mean a protocol disagreement.
			return fmt.Errorf("pgwire: scram: server rejected authentication: %s", part[2:])
		}
	}
	if vRaw == "" {
		return errors.New("pgwire: scram: server-final carried no verifier")
	}
	got, err := base64.StdEncoding.DecodeString(vRaw)
	if err != nil {
		return fmt.Errorf("pgwire: scram: bad verifier encoding: %w", err)
	}
	// Constant time: a byte-by-byte compare that returns early leaks how many
	// leading bytes matched, which is enough to forge a signature one byte at a
	// time over enough connection attempts.
	if subtle.ConstantTimeCompare(got, c.serverSignature) != 1 {
		return errors.New("pgwire: scram: server signature mismatch — the peer does not know the password")
	}
	return nil
}

func hmacSHA256(key, msg []byte) []byte {
	m := hmac.New(sha256.New, key)
	m.Write(msg)
	return m.Sum(nil)
}

// saslPrep applies the parts of SASLprep (RFC 4013) that matter for a password
// that is already valid UTF-8.
//
// Full SASLprep needs Unicode normalisation form KC plus the bidirectional
// checks, which is a table-driven job and not stdlib. This implements the
// mapping step — non-ASCII space characters map to U+0020, and the
// "commonly mapped to nothing" set is removed — and leaves the rest alone.
//
// The honest statement of the limit: a password containing characters that
// differ only after NFKC normalisation will not authenticate against a server
// that normalised it at SET time. That is a real gap, and it is preferable to
// the alternative of pretending to normalise. ASCII passwords, which is what
// this repo's cluster and the overwhelming majority of deployments use, are
// unaffected because SASLprep is the identity on printable ASCII.
func saslPrep(s string) string {
	// Fast path: printable ASCII is unchanged by every SASLprep step.
	ascii := true
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			ascii = false
			break
		}
	}
	if ascii {
		return s
	}
	var out []rune
	for _, r := range s {
		switch {
		case isNonASCIISpace(r):
			out = append(out, ' ')
		case isMappedToNothing(r):
			// dropped
		default:
			out = append(out, r)
		}
	}
	return string(out)
}

func isNonASCIISpace(r rune) bool {
	switch r {
	case 0x00A0, 0x1680, 0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005,
		0x2006, 0x2007, 0x2008, 0x2009, 0x200A, 0x200B, 0x202F, 0x205F, 0x3000:
		return true
	}
	return false
}

func isMappedToNothing(r rune) bool {
	switch r {
	case 0x00AD, 0x034F, 0x1806, 0x180B, 0x180C, 0x180D, 0x200C, 0x200D,
		0x2060, 0xFE00, 0xFE01, 0xFE02, 0xFE03, 0xFE04, 0xFE05, 0xFE06,
		0xFE07, 0xFE08, 0xFE09, 0xFE0A, 0xFE0B, 0xFE0C, 0xFE0D, 0xFE0E,
		0xFE0F, 0xFEFF:
		return true
	}
	return false
}
