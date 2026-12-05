package bounce

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

func testGenerator(t *testing.T) *Generator {
	t.Helper()
	g, err := NewGenerator("Bounces.Example.com", []byte(strings.Repeat("k", 32)))
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestGeneratorRoundTrip(t *testing.T) {
	g := testGenerator(t)
	id := uuid.NewString()
	address, err := g.AddressForRecipient(id)
	if err != nil {
		t.Fatal(err)
	}
	local, domain, _ := strings.Cut(address, "@")
	got, err := g.RecipientID(local + "@" + strings.ToUpper(domain))
	if err != nil {
		t.Fatal(err)
	}
	if got != id {
		t.Fatalf("RecipientID() = %s, want %s", got, id)
	}
}

func TestGeneratorRejectsTamperingAndWrongDomain(t *testing.T) {
	g := testGenerator(t)
	address, err := g.AddressForRecipient(uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	local, domain, _ := strings.Cut(address, "@")
	// Change the first signature character, guaranteeing the token changes.
	// Mutating the final base64url character is not reliable: for a 16-byte
	// tag, only two bits are significant in that character, and replacing it
	// with 'A' can leave an existing 'A' unchanged.
	identity, signature, ok := strings.Cut(strings.TrimPrefix(local, "b+"), ".")
	if !ok || identity == "" || signature == "" {
		t.Fatalf("generated VERP local-part has unexpected format: %q", local)
	}
	sig := []byte(signature)
	if sig[0] == 'A' {
		sig[0] = 'B'
	} else {
		sig[0] = 'A'
	}
	mutated := "b+" + identity + "." + string(sig) + "@" + domain
	if _, err := g.RecipientID(mutated); err == nil {
		t.Fatal("tampered token accepted")
	}
	if _, err := g.RecipientID(strings.Replace(address, domain, "other.example.com", 1)); err == nil {
		t.Fatal("wrong domain accepted")
	}
}

func TestGeneratorRejectsWeakSecret(t *testing.T) {
	if _, err := NewGenerator("example.com", []byte("short")); err == nil {
		t.Fatal("weak secret accepted")
	}
}

func TestGeneratorAttemptRoundTrip(t *testing.T) {
	g := testGenerator(t)
	id := uuid.NewString()

	address, err := g.AddressForAttempt(id, 2)
	if err != nil {
		t.Fatal(err)
	}

	local, _, _ := strings.Cut(address, "@")
	if len(local) > 64 {
		t.Fatalf("VERP local-part length = %d, want <= 64", len(local))
	}

	got, err := g.DecodeAddress(address)
	if err != nil {
		t.Fatal(err)
	}

	if got.RecipientID != id {
		t.Fatalf("RecipientID = %s, want %s", got.RecipientID, id)
	}
	if got.AttemptNumber != 2 || got.Legacy {
		t.Fatalf("identity = %+v, want attempt 2 and non-legacy", got)
	}
}

func TestGeneratorAttemptNumbersProduceDifferentAddresses(t *testing.T) {
	g := testGenerator(t)
	id := uuid.NewString()

	first, err := g.AddressForAttempt(id, 1)
	if err != nil {
		t.Fatal(err)
	}

	second, err := g.AddressForAttempt(id, 2)
	if err != nil {
		t.Fatal(err)
	}

	if first == second {
		t.Fatal("different delivery attempts produced the same VERP address")
	}
}

func TestGeneratorLegacyAddressRemainsVerifiable(t *testing.T) {
	g := testGenerator(t)
	id := uuid.NewString()

	address, err := g.AddressForRecipient(id)
	if err != nil {
		t.Fatal(err)
	}

	got, err := g.DecodeAddress(address)
	if err != nil {
		t.Fatal(err)
	}

	if got.RecipientID != id || !got.Legacy || got.AttemptNumber != 0 {
		t.Fatalf("legacy identity = %+v", got)
	}
}

func TestGeneratorRejectsInvalidAttemptNumbers(t *testing.T) {
	g := testGenerator(t)

	for _, attempt := range []int{0, -1, maxAttemptNumber + 1} {
		if _, err := g.AddressForAttempt(uuid.NewString(), attempt); err == nil {
			t.Fatalf("AddressForAttempt accepted attempt %d", attempt)
		}
	}
}

func TestGeneratorMaximumAttemptFitsSMTPLocalPart(t *testing.T) {
	g := testGenerator(t)

	address, err := g.AddressForAttempt(uuid.NewString(), maxAttemptNumber)
	if err != nil {
		t.Fatal(err)
	}

	local, _, _ := strings.Cut(address, "@")
	if len(local) != 64 {
		t.Fatalf("maximum-attempt local-part length = %d, want 64", len(local))
	}
}
