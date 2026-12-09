-- +goose Up

INSERT INTO templates (slug, channel, subject, body)
VALUES
    (
        'welcome',
        'email',
        'Welcome, {{.name}}',
        'Hello {{.name}},

Welcome to NotifyHub. Your account is ready to use.'
    ),
    (
        'password-reset',
        'email',
        'Reset your password, {{.name}}',
        'Hello {{.name}},

Use this link to reset your password: {{.link}}'
    )
ON CONFLICT (slug) DO NOTHING;

-- +goose Down

DELETE FROM templates WHERE slug IN ('welcome', 'password-reset');
