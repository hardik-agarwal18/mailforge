package delivery

import (
	"context"

	"mailforge/internal/outbound"
)

type BounceAddressGenerator interface {
	AddressForRecipient(recipientID string) (string, error)
}

// AttemptBounceAddressGenerator is implemented by generators that bind a VERP
// return-path to one delivery attempt. Processor prefers this interface while
// retaining the legacy interface for custom transports during migration.
type AttemptBounceAddressGenerator interface {
	AddressForAttempt(recipientID string, attemptNumber int) (string, error)
}

type Sender interface {
	Send(
		ctx context.Context,
		sender string,
		recipient string,
		rawMessage []byte,
	) error
}

// DetailedSender is optionally implemented by transports that can report the
// actual remote host and TLS properties used for a delivery attempt.
type DetailedSender interface {
	SendWithResult(
		ctx context.Context,
		sender string,
		recipient string,
		rawMessage []byte,
	) (outbound.DeliveryInfo, error)
}
