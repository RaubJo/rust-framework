//! Soft-deletion lifecycle and scopes on every supported database.

use crate::support::on_each_database;
use laravel::config::database::ConnectionConfig;
use laravel::db;
use laravel::container::Inject;
use laravel::event::Event;
use std::sync::Mutex;
use laravel::model::{BelongsTo, HasMany, HasManyThrough, Hooks, Relation, create, model};
use laravel::testing::prelude::*;
use laravel::time::Timestamp;

#[model]
pub struct Author {
    pub id: i64,
    pub name: String,
    #[has_many]
    pub posts: HasMany<Post>,
    #[has_many_through(Author::posts, Post::comments)]
    pub comments: HasManyThrough<Comment>,
}

#[model(soft_deletes, hooks)]
pub struct Post {
    pub id: i64,
    pub author_id: i64,
    pub title: String,
    pub locked: bool,
    #[column("removed_at")]
    pub deleted_at: Option<Timestamp>,
    pub updated_at: Timestamp,
    #[belongs_to]
    pub author: BelongsTo<Author>,
    #[has_many]
    pub comments: HasMany<Comment>,
}

impl Hooks for Post {
    async fn deleting(&self) -> laravel::Result<()> {
        laravel::abort_if(self.locked, 409)
    }

    async fn restoring(&self) -> laravel::Result<()> {
        laravel::abort_if(self.locked, 409)
    }
}

#[model]
pub struct Comment {
    pub id: i64,
    pub post_id: i64,
    pub body: String,
    #[belongs_to]
    pub post: BelongsTo<Option<Post>>,
}

#[derive(Default)]
pub struct Recorded {
    pub events: Mutex<Vec<&'static str>>,
}

pub fn app(connection: ConnectionConfig) -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_config(move |config, _| {
            config.database.default = "app".into();
            config.database.add_connection("app", connection);
        })
        .with_services(|app| {
            app.instance(Recorded::default());
        })
        .with_events(|events, _| {
            events.listen(|event: Event<laravel::model::Deleted<Post>>, recorded: Inject<Recorded>| async move {
                assert!(event.model.trashed());
                recorded.events.lock().unwrap().push("deleted");
            });
            events.listen(|event: Event<laravel::model::Restored<Post>>, recorded: Inject<Recorded>| async move {
                assert!(!event.model.trashed());
                recorded.events.lock().unwrap().push("restored");
            });
        })
        .create()
}

pub async fn seed() -> laravel::Result<(Author, Post, Post)> {
    let connection = db::default_connection()?;
    let schema = connection.schema();
    schema.create("authors", |table| {
        table.id();
        table.string("name");
    }).await?;
    schema.create("posts", |table| {
        table.id();
        table.big_integer("author_id");
        table.string("title");
        table.boolean("locked");
        table.timestamp("removed_at").nullable();
        table.timestamp("updated_at");
    }).await?;
    schema.create("comments", |table| {
        table.id();
        table.big_integer("post_id");
        table.string("body");
    }).await?;
    let author = create!(Author { name: "Taylor" }).await?;
    let live = create!(Post { author_id: author.id, title: "Live", locked: false }).await?;
    let deleted = create!(Post { author_id: author.id, title: "Deleted", locked: false }).await?;
    for post_id in [live.id, deleted.id] {
        create!(Comment { post_id, body: "Reply" }).await?;
    }
    Ok((author, live, deleted))
}

pub async fn lifecycle(app: Application) -> laravel::Result<()> {
    app.scope(async || {
        let (_, mut live, mut deleted) = seed().await?;
        deleted.delete().await?;
        assert!(deleted.trashed());
        assert_eq!(*laravel::resolve::<Recorded>().await?.events.lock().unwrap(), ["deleted"]);
        assert_eq!(deleted.deleted_at, Some(deleted.updated_at));
        assert!(Post::find(deleted.id).await?.is_none());
        assert!(<Post as laravel::routing::RouteModel>::find(deleted.id).await?.is_none());
        assert!(deleted.fresh().await?.unwrap().trashed());
        assert_eq!(Post::query().count().await?, 1);
        assert_eq!(Post::query().with_trashed().count().await?, 2);
        assert_eq!(Post::query().only_trashed().count().await?, 1);
        assert_eq!(Post::query().only_trashed().with_trashed().count().await?, 2);
        assert_eq!(Post::query().filter(Post::deleted_at.is_not_null()).with_trashed().count().await?, 1);
        deleted.restore().await?;
        assert!(!deleted.trashed());
        assert!(Post::find(deleted.id).await?.is_some());
        assert_eq!(*laravel::resolve::<Recorded>().await?.events.lock().unwrap(), ["deleted", "restored"]);
        live.locked = true;
        assert!(live.delete().await.is_err());
        assert!(!live.trashed());
        live.locked = false;
        live.delete().await?;
        live.locked = true;
        assert!(live.restore().await.is_err());
        assert!(live.trashed());
        live.locked = false;
        let id = live.id;
        live.force_delete().await?;
        assert!(Post::query().with_trashed().find(id).await?.is_none());
        assert_eq!(Post::destroy([deleted.id]).await?, 1);
        assert_eq!(Post::query().only_trashed().count().await?, 1);
        assert_eq!(db::table("posts").count().await?, 1);
        Ok(())
    }).await
}

pub async fn relationships_and_bulk_writes(app: Application) -> laravel::Result<()> {
    app.scope(async || {
        let (author, live, mut deleted) = seed().await?;
        deleted.delete().await?;
        assert_eq!(author.posts().count().await?, 1);
        assert_eq!(author.posts().with_trashed().count().await?, 2);
        assert_eq!(author.comments().count().await?, 1);
        let loaded = Author::query().with(Author::posts).with_count(Author::comments).find(author.id).await?.unwrap();
        assert_eq!(loaded.posts.len(), 1);
        assert_eq!(loaded.comments.count(), 1);
        assert_eq!(Author::query().has(Author::posts).count().await?, 1);
        assert_eq!(Author::query().has(Author::comments).count().await?, 1);
        let orphan = Comment::query().filter(Comment::post_id.eq(deleted.id)).first().await?.unwrap();
        assert!(orphan.post().first().await?.is_none());
        assert_eq!(Post::query().filter(Post::id.eq(deleted.id) | Post::id.eq(live.id)).count().await?, 1);
        let keys = Post::query().select_column(Post::id);
        assert_eq!(db::table("posts").filter(db::col("id").is_in(keys)).count().await?, 1);
        assert_eq!(db::union_all([Post::query(), Post::query().only_trashed()]).count().await?, 2);
        assert_eq!(author.posts().order_by(Post::id).limit(1).delete().await?, 1);
        assert_eq!(Post::query().count().await?, 0);
        assert_eq!(author.comments().count().await?, 0);
        assert_eq!(Post::query().only_trashed().order_by(Post::id).limit(1).restore().await?, 1);
        assert_eq!(Post::query().count().await?, 1);
        assert_eq!(Post::query().only_trashed().force_delete().await?, 1);
        assert_eq!(Post::query().with_trashed().count().await?, 1);
        assert_eq!(db::table("posts").delete().await?, 1);
        Ok(())
    }).await
}

on_each_database! {
    lifecycle => "laravel_soft_delete_lifecycle",
    relationships_and_bulk_writes => "laravel_soft_delete_relations",
}
