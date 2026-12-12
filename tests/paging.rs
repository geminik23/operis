use operis::{Access, Error, Operis};

#[test]
fn memory_pages_scope_before_count_and_limit() -> Result<(), Error> {
    let mut work = Operis::memory();
    let reader = work.register_actor();
    let agent = work.register_actor();
    for _ in 0..8 {
        work.create("A")?;
    }
    let mut ids = Vec::new();
    for _ in 0..5 {
        let id = work.create("B")?.id;
        ids.push(id);
        work.set_access(id, reader, Some(Access::Read))?;
        work.set_access(id, agent, Some(Access::Read))?;
    }
    ids.sort();
    let page = work.session(reader)?.page(2, None)?;
    assert_eq!(page.total, 5);
    assert_eq!(
        page.items.iter().map(|t| t.version.id).collect::<Vec<_>>(),
        ids[..2]
    );
    let cursor = page.next.unwrap();
    assert_eq!(work.page(2, Some(&cursor)), Err(Error::InvalidCursor));
    assert_eq!(
        work.via_agent(reader, agent)?.page(2, Some(&cursor)),
        Err(Error::InvalidCursor)
    );
    assert_eq!(
        Operis::memory().page(2, Some(&cursor)),
        Err(Error::InvalidCursor)
    );
    work.set_access(ids[2], reader, None)?;
    let page = work.session(reader)?.page(2, Some(&cursor))?;
    assert_eq!(page.total, 4);
    assert_eq!(
        page.items.iter().map(|t| t.version.id).collect::<Vec<_>>(),
        ids[3..]
    );
    assert!(page.next.is_none());
    assert_eq!(work.page(0, None), Err(Error::InvalidPageSize));
    assert_eq!(work.page(101, None), Err(Error::InvalidPageSize));
    Ok(())
}
