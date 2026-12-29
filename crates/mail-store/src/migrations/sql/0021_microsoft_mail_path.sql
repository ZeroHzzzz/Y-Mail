ALTER TABLE account ADD COLUMN microsoft_mail_path TEXT NOT NULL DEFAULT 'imap_smtp'
    CHECK (microsoft_mail_path IN ('imap_smtp', 'graph'));
