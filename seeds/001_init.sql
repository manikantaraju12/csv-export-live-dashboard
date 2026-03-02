CREATE TABLE IF NOT EXISTS users (
  id SERIAL PRIMARY KEY,
  name VARCHAR(255) NOT NULL,
  email VARCHAR(255) NOT NULL UNIQUE,
  created_at TIMESTAMP DEFAULT NOW()
);

INSERT INTO users (name, email)
SELECT
  'User ' || gs,
  'user' || gs || '@example.com'
FROM generate_series(1, 100000) AS gs
ON CONFLICT (email) DO NOTHING;

CREATE TABLE IF NOT EXISTS exports (
  export_id VARCHAR(64) PRIMARY KEY,
  status VARCHAR(32) NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT NOW(),
  started_at TIMESTAMP NULL,
  completed_at TIMESTAMP NULL,
  total_rows INTEGER NOT NULL DEFAULT 0,
  processed_rows INTEGER NOT NULL DEFAULT 0,
  file_path TEXT NULL,
  file_size BIGINT NULL,
  error_message TEXT NULL
);

CREATE INDEX IF NOT EXISTS idx_exports_created_at ON exports (created_at DESC);
