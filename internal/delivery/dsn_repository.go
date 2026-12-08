package delivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"

	"mailforge/internal/bounce"
	"mailforge/internal/dsn"
	"mailforge/internal/emailaddr"
)

var (
	ErrDSNRecipientMismatch = errors.New("DSN recipient does not match the VERP recipient")
	ErrDSNRecipientMissing  = errors.New("DSN recipient does not exist")
	ErrDSNMessageMismatch   = errors.New("DSN original Message-ID does not match the stored message")
	ErrDSNAttemptMismatch   = errors.New("DSN VERP attempt is newer than the recorded delivery attempt")
)

type DSNProcessResult struct {
	RecipientID string
	Action      string
	Status      string
	Duplicate   bool
	Stale       bool
	Suppressed  bool
}

// ProcessDSN validates a per-recipient, per-attempt VERP return-path, parses
// its DSN, and applies the status update and suppression decision in one
// PostgreSQL transaction. It is safe to call repeatedly with the same report.
// Legacy recipient-only VERP tokens remain verifiable, but can only mutate
// state when the recipient has exactly one recorded delivery attempt.
func (r *Repository) ProcessDSN(
	ctx context.Context,
	generator *bounce.Generator,
	envelopeRecipient string,
	rawReport []byte,
) (DSNProcessResult, error) {
	if generator == nil {
		return DSNProcessResult{}, errors.New("bounce address generator is required")
	}
	recipientID, verpAttempt, legacyVERP, err := generator.RecipientAttempt(envelopeRecipient)
	if err != nil {
		return DSNProcessResult{}, fmt.Errorf("verify DSN VERP address: %w", err)
	}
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

	var email, currentStatus, storedMessageID string
	var recordedAttempts int
	err = tx.QueryRow(ctx, `
		SELECT r.email, r.status, r.attempts, m.message_id
		FROM recipients r
		JOIN messages m ON m.id = r.message_id
		WHERE r.id = $1::uuid
		FOR UPDATE OF r
	`, recipientID).Scan(&email, &currentStatus, &recordedAttempts, &storedMessageID)
	if errors.Is(err, pgx.ErrNoRows) {
		return DSNProcessResult{}, ErrDSNRecipientMissing
	}
	if err != nil {
		return DSNProcessResult{}, fmt.Errorf("load DSN recipient: %w", err)
	}

	// A previously committed byte-identical report must be acknowledged before
	// strict parsing so retries from an older parser version remain idempotent.
	// The recipient row lock serializes first-time processing for this recipient.
	var duplicateAction, duplicateStatus string
	var duplicateStale bool
	err = tx.QueryRow(ctx, `
		SELECT action, enhanced_status_code,
		       stale OR
		       (attempt_number IS NULL AND $3::integer <> 1) OR
		       (attempt_number IS NOT NULL AND attempt_number < $3::integer)
		FROM processed_dsn_reports
		WHERE recipient_id = $1::uuid
		  AND report_sha256 = $2
	`, recipientID, reportHashHex, recordedAttempts).Scan(&duplicateAction, &duplicateStatus, &duplicateStale)
	if err == nil {
		if err := tx.Commit(ctx); err != nil {
			return DSNProcessResult{}, fmt.Errorf("commit duplicate DSN: %w", err)
		}
		return DSNProcessResult{
			RecipientID: recipientID,
			Action:      duplicateAction,
			Status:      duplicateStatus,
			Duplicate:   true,
			Stale:       duplicateStale,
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
	if report.OriginalMessageID != "" && report.OriginalMessageID != storedMessageID {
		return DSNProcessResult{}, fmt.Errorf("%w: expected %q, report says %q", ErrDSNMessageMismatch, storedMessageID, report.OriginalMessageID)
	}
	mailboxKey := finalMailbox.Local + "@" + strings.ToLower(finalMailbox.Domain)

	// v2 VERP tokens identify the exact attempt. A report for an earlier
	// attempt is retained for audit but must never override a newer attempt's
	// status, lease, retry schedule, or suppression decision. Legacy v1 tokens
	// have no attempt identity and are safe to apply only to a single-attempt
	// recipient.
	stale := false
	storedAttemptNumber := any(nil)
	if legacyVERP {
		stale = recordedAttempts != 1
	} else {
		if verpAttempt > recordedAttempts {
			return DSNProcessResult{}, ErrDSNAttemptMismatch
		}
		stale = verpAttempt < recordedAttempts
		storedAttemptNumber = verpAttempt
	}

	var reportID string
	err = tx.QueryRow(ctx, `
		INSERT INTO processed_dsn_reports (
			recipient_id, report_sha256, message_id, original_message_id,
			attempt_number, stale, final_recipient, action,
			enhanced_status_code, diagnostic, reporting_mta, remote_mta,
			original_envelope_id
		)
		VALUES (
			$1::uuid, $2, NULLIF($3, ''), NULLIF($4, ''), $5, $6,
			$7, $8, $9, NULLIF($10, ''), NULLIF($11, ''),
			NULLIF($12, ''), NULLIF($13, '')
		)
		ON CONFLICT (recipient_id, report_sha256) DO NOTHING
		RETURNING id::text
	`, recipientID, reportHashHex, report.MessageID, report.OriginalMessageID,
		storedAttemptNumber, stale, report.FinalRecipient, report.Action, report.Status,
		report.DiagnosticCode, report.ReportingMTA, report.RemoteMTA,
		report.OriginalEnvelopeID).Scan(&reportID)
	if errors.Is(err, pgx.ErrNoRows) {
		if err := tx.Commit(ctx); err != nil {
			return DSNProcessResult{}, fmt.Errorf("commit duplicate DSN: %w", err)
		}
		return DSNProcessResult{
			RecipientID: recipientID,
			Action:      report.Action,
			Status:      report.Status,
			Duplicate:   true,
			Stale:       stale,
		}, nil
	}
	if err != nil {
		return DSNProcessResult{}, fmt.Errorf("persist processed DSN report: %w", err)
	}

	result := DSNProcessResult{
		RecipientID: recipientID,
		Action:      report.Action,
		Status:      report.Status,
		Stale:       stale,
	}
	nextStatus := currentStatus
	eventType := "dsn_" + report.Action
	if stale {
		eventType = "dsn_stale_" + report.Action
	} else {
		switch report.Action {
		case "failed":
			if currentStatus != "suppressed" {
				nextStatus = "bounced"
				_, err = tx.Exec(ctx, `
					UPDATE recipients
					SET status = 'bounced', bounced_at = COALESCE(bounced_at, NOW()),
					    next_attempt_at = NULL, delivery_lease_until = NULL,
					    delivery_lease_token = NULL, last_enhanced_status_code = $2,
					    last_error = NULLIF($3, ''), updated_at = NOW()
					WHERE id = $1::uuid
				`, recipientID, report.Status, truncateDiagnostic(report.DiagnosticCode))
				if err != nil {
					return DSNProcessResult{}, fmt.Errorf("apply DSN failure to recipient: %w", err)
				}
			}
			if isHardBounceStatus(report.Status) && currentStatus != "suppressed" {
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
			// A positive DSN is stronger evidence than next-hop acceptance and
			// can resolve an ambiguous outcome. Do not reverse a prior hard bounce
			// or a deliberate suppression decision.
			if currentStatus != "bounced" && currentStatus != "suppressed" {
				nextStatus = "delivered"
				_, err = tx.Exec(ctx, `
					UPDATE recipients
					SET status = 'delivered',
					    delivered_at = COALESCE(delivered_at, NOW()),
					    final_delivery_confirmed_at = COALESCE(final_delivery_confirmed_at, NOW()),
					    next_attempt_at = NULL, delivery_lease_until = NULL,
					    delivery_lease_token = NULL, last_error = NULL,
					    updated_at = NOW()
					WHERE id = $1::uuid
				`, recipientID)
				if err != nil {
					return DSNProcessResult{}, fmt.Errorf("record final delivery confirmation: %w", err)
				}
			}
		case "delayed", "relayed", "expanded":
			// These DSN actions are useful audit information, but do not create a
			// second send or turn next-hop acceptance into a local retry.
		}
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO delivery_status_events (
			recipient_id, from_status, to_status, event_type,
			enhanced_status_code, diagnostic, remote_host
		)
		VALUES ($1::uuid, $2, $3, $4, $5, NULLIF($6, ''), NULLIF($7, ''))
	`, recipientID, currentStatus, nextStatus, eventType, report.Status, truncateDiagnostic(report.DiagnosticCode), report.RemoteMTA)
	if err != nil {
		return DSNProcessResult{}, fmt.Errorf("record DSN status event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return DSNProcessResult{}, fmt.Errorf("commit DSN status update: %w", err)
	}
	return result, nil
}

func isHardBounceStatus(status string) bool {
	return status == "5.1.1" || status == "5.1.3"
}

func truncateDiagnostic(value string) string {
	if len(value) > 2000 {
		return value[:2000]
	}
	return value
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
