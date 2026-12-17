-- 已部署的旧版 024 存有回复。保留原表和数据，统一通过视图读取一级评论。
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns
               WHERE table_schema='mirror' AND table_name='comments' AND column_name='parent_id') THEN
        CREATE VIEW mirror.root_comments AS
            SELECT project_id, comment_id, user_id, content, created_at FROM mirror.comments WHERE parent_id IS NULL;
    ELSE
        CREATE VIEW mirror.root_comments AS
            SELECT project_id, comment_id, user_id, content, created_at FROM mirror.comments;
    END IF;
END $$;
