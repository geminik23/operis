use operis::{Command, CommandId, Error, Sqlite};

fn main() -> Result<(), Error> {
    let dir = tempfile::tempdir().expect("temporary directory");
    futures_lite::future::block_on(async {
        let path = dir.path().join("tasks.db");
        let key = CommandId::new();
        let create = Command::Create("Check totals");
        let db = Sqlite::create(&path).await?;
        let original_actor = db.local().actor().to_string();
        let created = db.local().submit(key, create).await?;
        let id = created.id.to_string();
        db.close().await?;

        let db = Sqlite::open(&path).await?;
        let work = db.local();
        assert_eq!(work.actor(), original_actor.parse()?);
        assert_eq!(work.submit(key, create).await?, created);
        let task = work.get(id.parse()?).await?;
        work.submit(CommandId::new(), Command::Complete(task.version))
            .await?;
        println!("{}: {:?}", created.id, work.get(created.id).await?.status);
        db.close().await
    })
}
