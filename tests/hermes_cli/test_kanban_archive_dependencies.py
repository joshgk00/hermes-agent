import pytest

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc


@pytest.mark.parametrize('forced_status', [None, 'ready', 'review'])
def test_archived_prerequisite_never_releases_worker(tmp_path, monkeypatch, forced_status):
    monkeypatch.setenv('HERMES_HOME', str(tmp_path))
    kb.init_db()
    with kbc.connect() as conn:
        parent = kb.create_task(conn, title='implementation')
        child = kb.create_task(conn, title='review')
        kb.link_tasks(conn, parent, child)
        kb.archive_task(conn, parent)
        kb.recompute_ready(conn)
        assert kb.get_task(conn, child).status == 'todo'
        if forced_status:
            with conn:
                conn.execute('UPDATE tasks SET status=? WHERE id=?', (forced_status, child))
            claim = kb.claim_task if forced_status == 'ready' else kb.claim_review_task
            assert claim(conn, child) is None
        assert conn.execute('SELECT COUNT(*) FROM task_runs WHERE task_id=?', (child,)).fetchone()[0] == 0


def test_completion_still_releases_dependency(tmp_path, monkeypatch):
    monkeypatch.setenv('HERMES_HOME', str(tmp_path))
    kb.init_db()
    with kbc.connect() as conn:
        parent = kb.create_task(conn, title='implementation')
        child = kb.create_task(conn, title='review')
        kb.link_tasks(conn, parent, child)
        kb.complete_task(conn, parent, result='finished')
        assert kb.get_task(conn, child).status == 'ready'
        assert kb.claim_task(conn, child) is not None
