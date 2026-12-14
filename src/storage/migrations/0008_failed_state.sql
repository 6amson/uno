-- Terminal FAILED state for authorization attempts that never reached the
-- bank successfully (bank declined/errored, or a stuck PENDING authorize
-- abandoned by recovery). Previously such attempts stayed PENDING forever,
-- which would block the one-active-payment-per-order index in 0009.
ALTER TYPE payment_state ADD VALUE IF NOT EXISTS 'FAILED';
