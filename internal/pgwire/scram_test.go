package pgwire

import (
	"encoding/base64"
	"strings"
	"testing"
)

// The SCRAM test vector from RFC 7677 §3, which is the whole reason to have a
// vector: it pins the implementation to bytes someone else computed, so a subtle
// error in the HMAC chain or the base64 handling is caught rather than being
// consistent-with-itself-and-wrong.
func TestSCRAMRFC7677Vector(t *testing.T) {
	// From RFC 7677: user "user", password "pencil", client nonce
	// "rOprNGfwEbeRWgbNEkqO", server nonce suffix "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0",
	// salt base64 "W22ZaJ0SNY7soEsUEjb6gQ==", i=4096.
	c := &scramClient{
		password:    "pencil",
		clientNonce: "rOprNGfwEbeRWgbNEkqO",
	}
	// The RFC vector carries the username in the client-first-bare (n=user). The
	// production client sends n= (empty) because PostgreSQL takes the user from
	// the startup packet and ignores this field — but the auth message is computed
	// over whatever was sent, so to reproduce the RFC's bytes the test must set the
	// same bare message the RFC used. This is exactly why the field is retained on
	// the struct rather than reconstructed: the proof is over the literal message.
	c.firstBare = "n=user,r=" + c.clientNonce

	serverFirst := "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0," +
		"s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"

	final, err := c.final(serverFirst)
	if err != nil {
		t.Fatalf("final: %v", err)
	}

	// The RFC's expected client-final-message.
	const want = "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0," +
		"p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
	if final != want {
		t.Errorf("client-final mismatch:\n got %q\nwant %q", final, want)
	}

	// And the server signature the client will verify against. RFC value:
	const serverSigB64 = "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
	got := base64.StdEncoding.EncodeToString(c.serverSignature)
	if got != serverSigB64 {
		t.Errorf("server signature mismatch:\n got %q\nwant %q", got, serverSigB64)
	}

	// verify accepts the correct server-final and rejects a corrupted one.
	if err := c.verify("v=" + serverSigB64); err != nil {
		t.Errorf("verify rejected the correct server signature: %v", err)
	}
	if err := c.verify("v=" + base64.StdEncoding.EncodeToString([]byte("wrongwrongwrongwrongwrongwrong12"))); err == nil {
		t.Error("verify accepted a wrong server signature — the mutual-auth check is not working")
	}
}

func TestSCRAMRejectsReplayedNonce(t *testing.T) {
	c := &scramClient{password: "pw", clientNonce: "clientnonce123"}
	c.firstBare = "n=,r=" + c.clientNonce
	// A server-first whose nonce does not begin with the client's nonce is a
	// replay of some other exchange; final must refuse it.
	_, err := c.final("r=DIFFERENTnonce,s=" + base64.StdEncoding.EncodeToString([]byte("saltsalt")) + ",i=4096")
	if err == nil || !strings.Contains(err.Error(), "does not extend") {
		t.Errorf("expected a replay rejection, got %v", err)
	}
}

func TestSCRAMRejectsLowIterationCount(t *testing.T) {
	c := &scramClient{password: "pw", clientNonce: "n"}
	c.firstBare = "n=,r=n"
	_, err := c.final("r=nSERVER,s=" + base64.StdEncoding.EncodeToString([]byte("saltsalt")) + ",i=100")
	if err == nil || !strings.Contains(err.Error(), "4096") {
		t.Errorf("expected rejection of iteration count below 4096, got %v", err)
	}
}

func TestSCRAMRejectsMandatoryExtension(t *testing.T) {
	_, err := parseServerFirst("m=must-understand,r=abc,s=" +
		base64.StdEncoding.EncodeToString([]byte("saltsalt")) + ",i=4096")
	if err == nil || !strings.Contains(err.Error(), "extension") {
		t.Errorf("a server-first with a mandatory extension must be refused, got %v", err)
	}
}

func TestSASLPrepASCIIIdentity(t *testing.T) {
	// SASLprep is the identity on printable ASCII; a password that changed under
	// it would authenticate against a server that stored the unprepped form.
	for _, s := range []string{"pencil", "P@ssw0rd!", "a b c", "~tilde`"} {
		if got := saslPrep(s); got != s {
			t.Errorf("saslPrep(%q) = %q, want unchanged", s, got)
		}
	}
}

func TestSASLPrepMapsNonASCIISpace(t *testing.T) {
	// U+00A0 NO-BREAK SPACE maps to U+0020.
	if got := saslPrep("a b"); got != "a b" {
		t.Errorf("saslPrep mapped non-ASCII space wrong: got %q", got)
	}
	// U+00AD SOFT HYPHEN maps to nothing.
	if got := saslPrep("a­b"); got != "ab" {
		t.Errorf("saslPrep mapped-to-nothing wrong: got %q", got)
	}
}
