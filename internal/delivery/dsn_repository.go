package delivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"mailforge/internal/bounce"
	"mailforge/internal/dsn"
	"mailforge/internal/emailaddr"
)

var (
	ErrDSNRecipientMismatch = errors.New("DSN recipient does not match the VERP recipient")
	ErrDSNRecipientMissing  = errors.New("DSN recipient does not exist")
	ErrDSNAttemptMismatch   = errors.New("DSN VERP attempt does not match recipient delivery history")
)

type DSNProcessResult struct {
	RecipientID string
	Action      string
	Status      string
	Duplicate   bool
	Suppressed  bool
}

// ProcessDSN validates a per-recipient VERP return-path, parses its DSN, and
// applies the status update and suppression decision in one PostgreSQL
// transaction. It is safe to call repeatedly with the same report.
func (r *Repository) ProcessDSN(
	ctx context.Context,
	generator *bounce.Generator,
	envelopeRecipient string,
	rawReport []byte,
) (DSNProcessResult, error) {
	if generator == nil {
		return DSNProcessResult{}, errors.New("bounce address generator is required")
	}
	identity, err := generator.DecodeAddress(envelopeRecipient)
	if err != nil {
		return DSNProcessResult{}, fmt.Errorf("verify DSN VERP address: %w", err)
	}

	recipientID := identity.RecipientID
	reportAttempt := identity.AttemptNumber
	if err := dsn.ValidateReportSize(rawReport); err != nil {
		return DSNProcessResult{}, err
	}
	reportHash := sha256.Sum256(rawReport)
	reportHashHex := hex.EncodeToString(reportHash[:])

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return DSNProcessResult{}, fmt.Errorf("begin DSN transaction: %w", err)
	}
	defer tx.Rollback(context.Background())

	var email, currentStatus string
	var currentAttempts int
	var deliveryLeaseActive bool
	var finalDeliveryConfirmed bool
	var operatorReconciled bool
	var retryAuthorized bool

	err = tx.QueryRow(ctx, `
    SELECT
        r.email,
        r.status,
        r.attempts,
        COALESCE(r.delivery_lease_until > NOW(), FALSE),
        r.final_delivery_confirmed_at IS NOT NULL,
        EXISTS (
            SELECT 1
            FROM delivery_reconciliations dr
            WHERE dr.recipient_id = r.id
              AND (
                  dr.attempt_number IS NULL
                  OR (
                      dr.attempt_number = $2
                      AND dr.decision IN ('accepted', 'retry')
                  )
              )
        ),
        EXISTS (
            SELECT 1
            FROM delivery_reconciliations dr
            WHERE dr.recipient_id = r.id
              AND dr.attempt_number = $2
              AND dr.decision = 'retry'
        )
    FROM recipients r
    WHERE r.id = $1::uuid
    FOR UPDATE OF r
`, recipientID, reportAttempt).Scan(
		&email,
		&currentStatus,
		&currentAttempts,
		&deliveryLeaseActive,
		&finalDeliveryConfirmed,
		&operatorReconciled,
		&retryAuthorized,
	)

	if errors.Is(err, pgx.ErrNoRows) {
		return DSNProcessResult{}, ErrDSNRecipientMissing
	}
	if err != nil {
		return DSNProcessResult{}, fmt.Errorf("load DSN recipient: %w", err)
	}

	// The lock-taking query above may wait for an operator transaction. Under
	// READ COMMITTED, its subqueries can still use the statement's earlier
	// snapshot. Read the transition guards again in a new statement after the
	// recipient lock has been acquired.
	err = tx.QueryRow(ctx, `
    SELECT
        r.attempts,
        r.final_delivery_confirmed_at IS NOT NULL,
        EXISTS (
            SELECT 1
            FROM delivery_reconciliations dr
            WHERE dr.recipient_id = r.id
              AND (
                  dr.attempt_number IS NULL
                  OR (
                      dr.attempt_number = $2
                      AND dr.decision IN ('accepted', 'retry')
                  )
              )
        ),
        EXISTS (
            SELECT 1
            FROM delivery_reconciliations dr
            WHERE dr.recipient_id = r.id
              AND dr.attempt_number = $2
              AND dr.decision = 'retry'
        )
    FROM recipients r
    WHERE r.id = $1::uuid
`, recipientID, reportAttempt).Scan(
		&currentAttempts,
		&finalDeliveryConfirmed,
		&operatorReconciled,
		&retryAuthorized,
	)
	if err != nil {
		return DSNProcessResult{}, fmt.Errorf("reload DSN transition guards: %w", err)
	}

	if reportAttempt > currentAttempts {
		return DSNProcessResult{}, fmt.Errorf(
			"%w: token attempt %d is ahead of recipient attempt %d",
			ErrDSNAttemptMismatch,
			reportAttempt,
			currentAttempts,
		)
	}

	attemptIsCurrent := reportAttempt > 0 && reportAttempt == currentAttempts

	// A previously committed byte-identical report must be acknowledged before
	// strict parsing so retries from an older parser version remain idempotent.
	// The recipient row lock serializes first-time processing for this recipient.
	var duplicateAction, duplicateStatus string
	err = tx.QueryRow(ctx, `
    SELECT action, enhanced_status_code
    FROM processed_dsn_reports
    WHERE recipient_id = $1::uuid
      AND attempt_number = $2
      AND report_sha256 = $3
`, recipientID, reportAttempt, reportHashHex).Scan(
		&duplicateAction,
		&duplicateStatus,
	)
	if err == nil {
		if err := tx.Commit(ctx); err != nil {
			return DSNProcessResult{}, fmt.Errorf("commit duplicate DSN: %w", err)
		}
		return DSNProcessResult{
			RecipientID: recipientID,
			Action:      duplicateAction,
			Status:      duplicateStatus,
			Duplicate:   true,
		}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return DSNProcessResult{}, fmt.Errorf("check processed DSN report: %w", err)
	}

	// Only reports not previously committed are subject to current strict parsing.
	report, err := dsn.Parse(rawReport)
	if err != nil {
		return DSNProcessResult{}, err
	}
	finalMailbox, err := emailaddr.ParseMailbox(report.FinalRecipient)
	if err != nil {
		return DSNProcessResult{}, fmt.Errorf("invalid DSN Final-Recipient: %w", err)
	}
	if !emailaddr.Equal(email, report.FinalRecipient) {
		return DSNProcessResult{}, fmt.Errorf("%w: expected %q, report says %q", ErrDSNRecipientMismatch, email, report.FinalRecipient)
	}
	mailboxKey := finalMailbox.Local + "@" + strings.ToLower(finalMailbox.Domain)

	var reportID string
	err = tx.QueryRow(ctx, `
    INSERT INTO processed_dsn_reports (
        recipient_id, attempt_number, report_sha256, message_id,
        final_recipient, action, enhanced_status_code, diagnostic,
        reporting_mta, remote_mta, original_envelope_id
    )
    VALUES (
        $1::uuid, $2, $3, NULLIF($4, ''), $5, $6, $7,
        NULLIF($8, ''), NULLIF($9, ''), NULLIF($10, ''), NULLIF($11, '')
    )
    ON CONFLICT (recipient_id, attempt_number, report_sha256) DO NOTHING
    RETURNING id::text
`, recipientID, reportAttempt, reportHashHex,
		report.MessageID, report.FinalRecipient, report.Action, report.Status,
		report.DiagnosticCode, report.ReportingMTA, report.RemoteMTA,
		report.OriginalEnvelopeID).Scan(&reportID)

	if errors.Is(err, pgx.ErrNoRows) {
		if err := tx.Commit(ctx); err != nil {
			return DSNProcessResult{}, fmt.Errorf("commit duplicate DSN: %w", err)
		}
		return DSNProcessResult{RecipientID: recipientID, Action: report.Action, Status: report.Status, Duplicate: true}, nil
	}
	if err != nil {
		return DSNProcessResult{}, fmt.Errorf("persist processed DSN report: %w", err)
	}

	result := DSNProcessResult{RecipientID: recipientID, Action: report.Action, Status: report.Status}
	nextStatus := currentStatus
	eventType := "dsn_" + report.Action
	switch report.Action {
	case "failed":
		if attemptIsCurrent && shouldApplyFailedDSN(
			currentStatus,
			finalDeliveryConfirmed,
			operatorReconciled,
		) {
			nextStatus = "bounced"
			tag, updateErr := tx.Exec(ctx, `
    UPDATE recipients
    SET status = 'bounced',
        bounced_at = COALESCE(bounced_at, NOW()),
        next_attempt_at = NULL,
        delivery_lease_until = NULL,
        delivery_lease_token = NULL,
        last_enhanced_status_code = $2,
        last_error = NULLIF($3, ''),
        updated_at = NOW()
    WHERE id = $1::uuid
      AND attempts = $4
      AND status IN ('pending', 'delivering', 'deferred', 'delivered', 'unknown')
      AND final_delivery_confirmed_at IS NULL
      AND NOT EXISTS (
          SELECT 1
          FROM delivery_reconciliations dr
          WHERE dr.recipient_id = recipients.id
            AND (
                dr.attempt_number IS NULL
                OR (
                    dr.attempt_number = $4
                    AND dr.decision IN ('accepted', 'retry')
                )
            )
      )
`, recipientID, report.Status, truncateDiagnostic(report.DiagnosticCode), reportAttempt)

			if updateErr != nil {
				return DSNProcessResult{}, fmt.Errorf("apply DSN failure to recipient: %w", updateErr)
			}
			if tag.RowsAffected() != 1 {
				// Keep the history event, but do not claim a state transition if
				// the guarded update did not change exactly one recipient row.
				nextStatus = currentStatus
			}
		}
		if attemptIsCurrent && isHardBounceStatus(report.Status) && !finalDeliveryConfirmed && !retryAuthorized {
			_, err = tx.Exec(ctx, `
				INSERT INTO recipient_suppressions (
					email, mailbox_key, reason, source, source_dsn_report_id, diagnostic
				)
				VALUES ($1, $2, 'hard_bounce', 'dsn', $3::uuid, NULLIF($4, ''))
				ON CONFLICT (mailbox_key) DO UPDATE
				SET reason = EXCLUDED.reason,
				    source = EXCLUDED.source,
				    source_dsn_report_id = EXCLUDED.source_dsn_report_id,
				    diagnostic = EXCLUDED.diagnostic,
				    updated_at = NOW()
			`, email, mailboxKey, reportID, truncateDiagnostic(report.DiagnosticCode))
			if err != nil {
				return DSNProcessResult{}, fmt.Errorf("suppress hard-bounced recipient: %w", err)
			}
			result.Suppressed = true
		}
	case "delivered":
		// Once an operator has committed a retry for this attempt, a late
		// delivered report is history only and must not cancel that retry.
		if attemptIsCurrent && !retryAuthorized {
			_, confirmErr := tx.Exec(ctx, `
            UPDATE recipients
            SET final_delivery_confirmed_at = COALESCE(final_delivery_confirmed_at, NOW()),
                updated_at = NOW()
            WHERE id = $1::uuid
              AND attempts = $2
        `, recipientID, reportAttempt)
			if confirmErr != nil {
				return DSNProcessResult{}, fmt.Errorf("record final delivery confirmation: %w", confirmErr)
			}

			// Do not revoke an active worker's lease. recordOutcome takes the
			// same recipient lock and will observe the confirmation marker before
			// persisting the worker's SMTP result and delivery_attempts row.
			if currentStatus != "delivering" || !deliveryLeaseActive {
				tag, updateErr := tx.Exec(ctx, `
            UPDATE recipients
            SET status = 'delivered',
                delivered_at = COALESCE(delivered_at, NOW()),
                next_attempt_at = NULL,
                delivery_lease_until = NULL,
                delivery_lease_token = NULL,
                last_error = NULL,
                updated_at = NOW()
            WHERE id = $1::uuid
              AND attempts = $2
              AND status IN ('pending', 'delivering', 'deferred', 'delivered', 'unknown')
        `, recipientID, reportAttempt)

				if updateErr != nil {
					return DSNProcessResult{}, fmt.Errorf(
						"apply final delivery confirmation: %w", updateErr,
					)
				}
				if tag.RowsAffected() == 1 {
					// The recipient is no longer being processed by an active SMTP
					// worker, so final delivery can safely become its current state.
					nextStatus = "delivered"
				}
			}
		}
	case "delayed", "relayed", "expanded":
		// These DSN actions are useful audit information, but do not create a
		// second send or turn next-hop acceptance into a local retry.
	}

	eventDiagnostic := truncateDiagnostic(report.DiagnosticCode)

	if !attemptIsCurrent {
		eventDiagnostic = appendDiagnosticNote(
			eventDiagnostic,
			fmt.Sprintf(
				"DSN attempt %d is stale or legacy; current recipient attempt is %d; recipient state preserved by transition policy",
				reportAttempt,
				currentAttempts,
			),
		)
	} else if report.Action == "failed" && nextStatus == currentStatus {
		eventDiagnostic = appendDiagnosticNote(
			eventDiagnostic,
			"DSN failure retained in history; recipient state preserved by transition policy",
		)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO delivery_status_events (
			recipient_id, from_status, to_status, event_type,
			enhanced_status_code, diagnostic, remote_host
		)
		VALUES ($1::uuid, $2, $3, $4, $5, NULLIF($6, ''), NULLIF($7, ''))
	`, recipientID, currentStatus, nextStatus, eventType, report.Status, eventDiagnostic, report.RemoteMTA)
	if err != nil {
		return DSNProcessResult{}, fmt.Errorf("record DSN status event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return DSNProcessResult{}, fmt.Errorf("commit DSN status update: %w", err)
	}
	return result, nil
}

// shouldApplyFailedDSN defines how a permanent destination failure affects
// the recipient's current state. A normal SMTP 250 is only next-hop acceptance,
// so a later failed DSN may move delivered to bounced. A final-delivery DSN or
// an explicit operator reconciliation is stronger evidence and is preserved.
// An unresolved unknown outcome can be resolved by a definitive failed DSN.
func shouldApplyFailedDSN(currentStatus string, finalDeliveryConfirmed, operatorReconciled bool) bool {
	if finalDeliveryConfirmed || operatorReconciled {
		return false
	}
	switch currentStatus {
	case "pending", "delivering", "deferred", "delivered", "unknown":
		return true
	default:
		return false
	}
}

func isHardBounceStatus(status string) bool {
	return status == "5.1.1" || status == "5.1.3"
}

func truncateDiagnostic(value string) string {
	if len(value) > 2000 {
		return truncateUTF8(value, 2000)
	}
	return value
}

func appendDiagnosticNote(diagnostic, note string) string {
	const maxBytes = 2000

	separator := "; "
	available := maxBytes - len(note)

	if diagnostic != "" {
		available -= len(separator)
	}

	if available < 0 {
		return truncateDiagnostic(note)
	}

	if len(diagnostic) > available {
		diagnostic = truncateUTF8(diagnostic, available)
	}

	if diagnostic == "" {
		return truncateDiagnostic(note)
	}

	return diagnostic + separator + note
}

// truncateUTF8 truncates a string without splitting a multi-byte UTF-8 code point.
func truncateUTF8(value string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(value) <= maxBytes {
		return value
	}

	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(value[cut]) {
		cut--
	}
	return value[:cut]
}

// SuppressionKey is exported for tests and administration tooling. It keeps
// the local-part case-sensitive and normalizes only the DNS domain.
func SuppressionKey(address string) (string, error) {
	mailbox, err := emailaddr.ParseMailbox(address)
	if err != nil {
		return "", err
	}
	return mailbox.Local + "@" + strings.ToLower(mailbox.Domain), nil
}
