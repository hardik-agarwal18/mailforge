package delivery

import (
	"context"
	"testing"
	"time"
)

func TestIntegrationDeliveredDSNRecordsConfirmationForTerminalRecipient(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients
		SET status = 'bounced',
		    attempts = 1,
		    bounced_at = NOW()
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatal(err)
	}

	repository := NewRepository(db)
	generator, verp := newTestVERPForAttempt(t, recipientID, 1)
	if _, err := repository.ProcessDSN(
		ctx, generator, verp, deliveredDSNReport(),
	); err != nil {
		t.Fatalf("ProcessDSN delivered report: %v", err)
	}

	// A later first-seen hard bounce for this same attempt must see the
	// delivered report's confirmation, even though the terminal status stayed
	// bounced when that delivered report was processed.
	result, err := repository.ProcessDSN(
		ctx, generator, verp, failedHardBounceDSNReport(),
	)
	if err != nil {
		t.Fatalf("ProcessDSN failed report: %v", err)
	}
	if result.Suppressed {
		t.Fatalf("result = %#v, confirmed delivery must prevent suppression", result)
	}

	assertRecipientDeliveryState(t, ctx, db, recipientID, "bounced", true, true)

	var suppressions int
	if err := db.QueryRow(ctx, `
		SELECT COUNT(*)::integer
		FROM recipient_suppressions
		WHERE mailbox_key = 'recipient@example.test'
	`).Scan(&suppressions); err != nil {
		t.Fatal(err)
	}
	if suppressions != 0 {
		t.Fatalf("suppression rows = %d, want 0", suppressions)
	}
}

func TestIntegrationDSNReadsReconciliationAfterRecipientLockWait(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients
		SET status = 'unknown',
		    unknown_at = NOW(),
		    attempts = 1
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatal(err)
	}

	operatorTx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer operatorTx.Rollback(context.Background())

	var operatorPID int
	if err := operatorTx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&operatorPID); err != nil {
		t.Fatal(err)
	}
	var lockedID string
	if err := operatorTx.QueryRow(ctx, `
		SELECT id::text
		FROM recipients
		WHERE id = $1::uuid
		FOR UPDATE
	`, recipientID).Scan(&lockedID); err != nil {
		t.Fatal(err)
	}

	type processResult struct {
		result DSNProcessResult
		err    error
	}
	done := make(chan processResult, 1)
	generator, verp := newTestVERPForAttempt(t, recipientID, 1)
	go func() {
		result, processErr := NewRepository(db).ProcessDSN(
			ctx, generator, verp, failedHardBounceDSNReport(),
		)
		done <- processResult{result: result, err: processErr}
	}()

	// Ensure ProcessDSN's lock-taking statement has started and is waiting
	// before the operator transaction commits its reconciliation record.
	deadline := time.Now().Add(3 * time.Second)
	waiting := false
	for time.Now().Before(deadline) {
		if err := db.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1
				FROM pg_stat_activity
				WHERE datname = current_database()
				  AND wait_event_type = 'Lock'
				  AND $1 = ANY(pg_blocking_pids(pid))
				  AND query LIKE '%FOR UPDATE OF r%'
			)
		`, operatorPID).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !waiting {
		_ = operatorTx.Rollback(ctx)
		<-done
		t.Fatal("ProcessDSN did not wait for the recipient row lock")
	}

	if _, err := operatorTx.Exec(ctx, `
		UPDATE recipients
		SET status = 'deferred',
		    next_attempt_at = NOW() + INTERVAL '1 hour',
		    delivery_lease_until = NULL,
		    delivery_lease_token = NULL
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatal(err)
	}
	if _, err := operatorTx.Exec(ctx, `
		INSERT INTO delivery_reconciliations (
			recipient_id, attempt_number, decision, actor, database_role,
			reason, from_status, to_status
		)
		VALUES (
			$1::uuid, 1, 'retry', 'oncall@example.test', current_user,
			'Verified that the remote MTA did not accept the message',
			'unknown', 'deferred'
		)
	`, recipientID); err != nil {
		t.Fatal(err)
	}
	if err := operatorTx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	processed := <-done
	if processed.err != nil {
		t.Fatalf("ProcessDSN: %v", processed.err)
	}
	if processed.result.Suppressed {
		t.Fatalf("result = %#v, authorized retry must not be suppressed", processed.result)
	}

	var status string
	var retryScheduled bool
	if err := db.QueryRow(ctx, `
		SELECT status, next_attempt_at IS NOT NULL
		FROM recipients
		WHERE id = $1::uuid
	`, recipientID).Scan(&status, &retryScheduled); err != nil {
		t.Fatal(err)
	}
	if status != "deferred" || !retryScheduled {
		t.Fatalf("status=%q retry_scheduled=%t; want deferred/true", status, retryScheduled)
	}

	var suppressions int
	if err := db.QueryRow(ctx, `
		SELECT COUNT(*)::integer
		FROM recipient_suppressions
		WHERE mailbox_key = 'recipient@example.test'
	`).Scan(&suppressions); err != nil {
		t.Fatal(err)
	}
	if suppressions != 0 {
		t.Fatalf("suppression rows = %d, want 0", suppressions)
	}
}

func TestIntegrationDeliveredDSNDoesNotRevokeActiveWorkerLease(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, messageID := integrationCreateRecipient(t, ctx, db)
	sender := &integrationSender{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	processor := NewProcessor(NewRepository(db), sender)
	job := DeliveryJob{
		RecipientID: recipientID,
		MessageID:   messageID,
		Email:       "recipient@example.test",
	}

	processDone := make(chan error, 1)
	go func() {
		processDone <- processor.Process(ctx, job)
	}()

	select {
	case <-sender.started:
	case <-ctx.Done():
		t.Fatal("delivery worker did not enter SMTP send")
	}

	var status, leaseToken string
	var attempts int
	if err := db.QueryRow(ctx, `
		SELECT status, attempts, delivery_lease_token::text
		FROM recipients
		WHERE id = $1::uuid
	`, recipientID).Scan(&status, &attempts, &leaseToken); err != nil {
		t.Fatal(err)
	}
	if status != "delivering" || attempts != 1 || leaseToken == "" {
		t.Fatalf("active delivery = %s/%d/token=%q; want delivering/1/non-empty token", status, attempts, leaseToken)
	}

	generator, verp := newTestVERPForAttempt(t, recipientID, 1)
	if _, err := NewRepository(db).ProcessDSN(ctx, generator, verp, deliveredDSNReport()); err != nil {
		t.Fatalf("ProcessDSN delivered report during SMTP send: %v", err)
	}

	var confirmed bool
	var tokenAfterDSN string
	if err := db.QueryRow(ctx, `
		SELECT status, delivery_lease_token::text, final_delivery_confirmed_at IS NOT NULL
		FROM recipients
		WHERE id = $1::uuid
	`, recipientID).Scan(&status, &tokenAfterDSN, &confirmed); err != nil {
		t.Fatal(err)
	}
	if status != "delivering" || tokenAfterDSN != leaseToken || !confirmed {
		t.Fatalf("recipient after delivered DSN = %s/token=%q/confirmed=%t; want active lease preserved and confirmation recorded", status, tokenAfterDSN, confirmed)
	}

	close(sender.release)
	select {
	case err := <-processDone:
		if err != nil {
			t.Fatalf("worker failed to persist SMTP outcome after delivered DSN: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("delivery worker did not finish after SMTP sender was released")
	}

	var attemptStatus string
	if err := db.QueryRow(ctx, `
		SELECT r.status, r.attempts, r.final_delivery_confirmed_at IS NOT NULL,
		       a.status
		FROM recipients r
		JOIN delivery_attempts a
		  ON a.recipient_id = r.id AND a.attempt_number = 1
		WHERE r.id = $1::uuid
	`, recipientID).Scan(&status, &attempts, &confirmed, &attemptStatus); err != nil {
		t.Fatal(err)
	}
	if status != "delivered" || attempts != 1 || !confirmed || attemptStatus != "success" {
		t.Fatalf("final delivery = %s/%d/confirmed=%t/attempt=%s; want delivered/1/true/success", status, attempts, confirmed, attemptStatus)
	}
}

func TestIntegrationDeliveredDSNDoesNotCancelOperatorAuthorizedRetry(t *testing.T) {
	db := integrationPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recipientID, _ := integrationCreateRecipient(t, ctx, db)
	if _, err := db.Exec(ctx, `
		UPDATE recipients
		SET status = 'unknown', unknown_at = NOW(), attempts = 1
		WHERE id = $1::uuid
	`, recipientID); err != nil {
		t.Fatal(err)
	}

	repository := NewRepository(db)
	if err := repository.ReconcileUnknownRecipient(ctx, UnknownReconciliation{
		RecipientID: recipientID,
		Decision:    "retry",
		Actor:       "oncall@example.test",
		Reason:      "Verified the remote MTA did not accept the message",
	}); err != nil {
		t.Fatalf("authorize operator retry: %v", err)
	}

	generator, verp := newTestVERPForAttempt(t, recipientID, 1)
	if _, err := repository.ProcessDSN(ctx, generator, verp, deliveredDSNReport()); err != nil {
		t.Fatalf("ProcessDSN late delivered report: %v", err)
	}

	var status string
	var retryScheduled, confirmed bool
	if err := db.QueryRow(ctx, `
		SELECT status, next_attempt_at IS NOT NULL,
		       final_delivery_confirmed_at IS NOT NULL
		FROM recipients
		WHERE id = $1::uuid
	`, recipientID).Scan(&status, &retryScheduled, &confirmed); err != nil {
		t.Fatal(err)
	}
	if status != "deferred" || !retryScheduled || confirmed {
		t.Fatalf("recipient after late delivered DSN = %s/retry=%t/confirmed=%t; want deferred/true/false", status, retryScheduled, confirmed)
	}

	claimed, err := repository.ClaimRecipient(ctx, recipientID)
	if err != nil {
		t.Fatalf("claim authorized retry: %v", err)
	}
	if claimed == nil || claimed.Attempts != 2 {
		t.Fatalf("claimed retry = %#v; want attempt 2", claimed)
	}
	if err := db.QueryRow(ctx, `
		SELECT final_delivery_confirmed_at IS NOT NULL
		FROM recipients
		WHERE id = $1::uuid
	`, recipientID).Scan(&confirmed); err != nil {
		t.Fatal(err)
	}
	if confirmed {
		t.Fatal("previous attempt's delivery confirmation leaked into operator-authorized retry")
	}
}
