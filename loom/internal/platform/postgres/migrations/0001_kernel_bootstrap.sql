CREATE TABLE IF NOT EXISTS loom_kernel_bootstrap (
    name text NOT NULL UNIQUE,
    installed_at timestamptz NOT NULL DEFAULT now()
);
