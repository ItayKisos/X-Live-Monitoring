"""008 - allow long video preview URLs in tweet tables."""

from sqlalchemy import text


def upgrade(conn, suffix: str) -> None:
    for table in ("tweets_users_posts", "tweets_hashtags_posts"):
        conn.execute(text(
            f"ALTER TABLE `{table}_{suffix}` MODIFY `video_preview_image_url` TEXT NULL"
        ))
