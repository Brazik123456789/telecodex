-- Additive empty schema only. New proof rows are written by the qualified native transaction.
CREATE TABLE IF NOT EXISTS group_new_generations (
    session_id INTEGER NOT NULL,
    manual_generation INTEGER NOT NULL,
    owner_id INTEGER NOT NULL,
    chat_id INTEGER NOT NULL,
    topic_id INTEGER NOT NULL,
    group_epoch INTEGER NOT NULL,
    cwd TEXT NOT NULL,
    turn_boundary INTEGER NOT NULL,
    native_update_id INTEGER NOT NULL UNIQUE,
    request_nonce TEXT NOT NULL UNIQUE,
    PRIMARY KEY (session_id, manual_generation)
);
CREATE TRIGGER IF NOT EXISTS group_new_generation_immutable_update
BEFORE UPDATE ON group_new_generations
BEGIN SELECT RAISE(ABORT, 'immutable group New boundary'); END;
CREATE TRIGGER IF NOT EXISTS group_new_generation_immutable_delete
BEFORE DELETE ON group_new_generations
BEGIN SELECT RAISE(ABORT, 'immutable group New boundary'); END;
