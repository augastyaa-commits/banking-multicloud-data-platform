CREATE TABLE IF NOT EXISTS borrowers (
    borrower_id VARCHAR(36) PRIMARY KEY,
    full_name VARCHAR(120) NOT NULL,
    email VARCHAR(150) UNIQUE NOT NULL,
    city VARCHAR(80),
    annual_income NUMERIC(12, 2) NOT NULL CHECK (annual_income >= 100000),
    credit_score INT CHECK (credit_score BETWEEN 300 AND 900),
    risk_tier VARCHAR(20) NOT NULL CHECK (risk_tier IN ('LOW', 'MEDIUM', 'HIGH')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_borrowers_updated_at ON borrowers(updated_at);


CREATE TABLE IF NOT EXISTS loan_transactions (
    transaction_id VARCHAR(36) PRIMARY KEY,
    loan_id VARCHAR(36) NOT NULL,
    borrower_id VARCHAR(36) NOT NULL REFERENCES borrowers(borrower_id) ON DELETE CASCADE,
    loan_amount NUMERIC(12, 2) NOT NULL CHECK (loan_amount > 1000),
    interest_rate NUMERIC(5, 2) NOT NULL CHECK (interest_rate >= 0),
    term_months INT NOT NULL CHECK (term_months > 0),
    loan_status VARCHAR(20) NOT NULL CHECK (loan_status IN ('ACTIVE', 'DELINQUENT', 'REJECTED', 'CLOSED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    transaction_type VARCHAR(30) NOT NULL CHECK (transaction_type IN ('DISBURSEMENT', 'REPAYMENT', 'FEE', 'DEFAULT_NOTICE'))
);

CREATE INDEX idx_loan_tx_borrower_id on loan_transactions(borrower_id);
CREATE INDEX idx_loan_tx_created_at on loan_transactions(created_at);