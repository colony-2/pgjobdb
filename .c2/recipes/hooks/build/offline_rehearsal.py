"""Required PostgreSQL 17.9 admission and physical-restore rehearsal on disposable state."""

import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys


def postgres_tool(name):
    found = shutil.which(name)
    if not found:
        raise RuntimeError(f'missing approved PostgreSQL executable: {name}')
    path = Path(found).resolve()
    with path.open('rb') as source:
        prefix = source.read(512)
    if prefix.startswith(b'#!/bin/sh\n'):
        wrapper = re.fullmatch(rb"#!/bin/sh\nexec '(/nix/store/[^'\n]+/bin/" + name.encode() + rb")' \"\$@\"\n", prefix)
        if not wrapper:
            raise RuntimeError(f'unrecognized PostgreSQL package launcher: {name}')
        path = Path(os.fsdecode(wrapper[1]))
    return str(path)


def execute(args, *, capture=False, server_user=False, env=None):
    args = list(map(str, args))
    print('$', repr(args), flush=True)
    privileges = {'user': 65534, 'group': 65534, 'extra_groups': []} if server_user else {}
    completed = subprocess.run(args, check=True, timeout=90, env=env, **privileges,
                               stdout=subprocess.PIPE if capture else None)
    return completed.stdout


def physical_copy(root, name):
    target = root / name
    target.mkdir(mode=0o700)
    os.chown(target, 65534, 65534)
    execute([postgres_tool('pg_basebackup'), '-h', root / 'socket', '-p', 55439, '-U', 'backup', '-D', target,
             '-X', 'stream', '--checkpoint=fast'], server_user=True)
    execute([postgres_tool('pg_verifybackup'), target], server_user=True)
    return target


def checkpoint(root, lane):
    shared = {'seeded': 'seeded-shared', 'direct': 'shared'}[lane]
    shutil.copytree(root / shared, root / f'{lane}-restored-shared')
    physical_copy(root, f'{lane}-restored')


def shared_manifest(path):
    return {str(file.relative_to(path)): hashlib.sha256(file.read_bytes()).hexdigest()
            for file in sorted(path.rglob('*')) if file.is_file()}


def rehearse(root, tests, frozen):
    if os.geteuid() != 0:
        raise RuntimeError('offline rehearsal requires separate local operator and writer OS identities')
    tools = {name: postgres_tool(name) for name in ('postgres', 'pg_basebackup', 'pg_verifybackup', 'pg_ctl', 'initdb', 'psql')}
    for name in ('postgres', 'pg_basebackup', 'pg_verifybackup', 'pg_ctl'):
        output = execute([tools[name], '--version'], capture=True, server_user=True).decode().strip()
        print(output, flush=True)
        if output != f'{name} (PostgreSQL) 17.9':
            raise RuntimeError(f'unexpected approved PostgreSQL version: {output}')

    root.mkdir(mode=0o755)
    socket = root / 'socket'
    restore_socket = root / 'restore-socket'
    source = root / 'data'
    seeded_socket = root / 'seeded-socket'
    direct_socket = root / 'direct-socket'
    for path in (socket, restore_socket, seeded_socket, direct_socket, source):
        path.mkdir(mode=0o755 if path != source else 0o700)
        os.chown(path, 65534, 65534)
    running = []

    def start(data, sock):
        running.append(data)
        execute([tools['pg_ctl'], '-D', data, '-l', data / 'server.log', '-o',
                 f"-c listen_addresses='' -k {sock} -p 55439", '-w', 'start'], server_user=True)

    def query(sock, role, database, statement):
        return execute([tools['psql'], '-qXAt', '-h', sock, '-p', 55439, '-U', role, '-d', database,
                        '-v', 'ON_ERROR_STOP=1', '-c', statement], capture=True)

    def control(sock, statement):
        return query(sock, 'operator', 'postgres', statement)

    def snapshot(sock):
        return query(sock, 'retirement_writer', 'retirement_fixture', '''
SELECT to_jsonb(row) FROM pgjobdb.installation row;
SELECT to_jsonb(row) FROM pgjobdb_offline.retirement_commits row ORDER BY to_jsonb(row)::text;
''')

    try:
        execute([tools['initdb'], '--auth=peer', '-U', 'operator', '-D', source], server_user=True)
        (source / 'pg_hba.conf').write_text('local all all peer map=disposable\nlocal replication backup peer map=disposable\n')
        (source / 'pg_ident.conf').write_text(
            'disposable root operator\ndisposable root retirement_writer\n'
            'disposable root retirement_two_hop\ndisposable root retirement_refusal\n'
            'disposable daemon retirement_writer\ndisposable nobody backup\n')
        start(source, socket)
        control(socket, 'CREATE ROLE backup LOGIN REPLICATION NOSUPERUSER')
        shared = root / 'shared'
        env = dict(os.environ, PGJOBDB_TEST_FORMAT17_FIXTURE=str(frozen), PGJOBDB_TEST_DISPOSABLE_POSIX_DENIAL='1',
                   PGJOBDB_TEST_DISPOSABLE_POSIX_SHARE=str(shared),
                   PGJOBDB_TEST_DIRECT_PSQL=tools['psql'],
                   PGJOBDB_TEST_RECOVERY_POINT_HOOK=str(Path(__file__).resolve()),
                   PGJOBDB_TEST_OFFLINE_CONTROL_DSN=f'host={socket} port=55439 dbname=postgres user=operator sslmode=disable')
        seeded = dict(env, PGJOBDB_TEST_DISPOSABLE_POSIX_SHARE=str(root / 'seeded-shared'))
        execute([tests, '-test.v', '-test.run=^TestOfflineRetirementSeededTwoHop$'], env=seeded)
        start(root / 'seeded-restored', seeded_socket)
        seeded_catalog = "SELECT oid,datname,datallowconn FROM pg_database WHERE datname='retirement_seeded'"
        expected_catalog = control(socket, seeded_catalog)
        if not expected_catalog.endswith(b'|retirement_seeded|f\n') or expected_catalog != control(seeded_socket, seeded_catalog):
            raise RuntimeError('restored older-format OID or closed admission differs')
        control(seeded_socket, 'ALTER DATABASE retirement_seeded ALLOW_CONNECTIONS true')
        actual = query(seeded_socket, 'retirement_two_hop', 'retirement_seeded', (root / 'seeded-snapshot.sql').read_text())
        if actual != (root / 'seeded-baseline.json').read_bytes():
            raise RuntimeError('restored older-format job identities or exact work differ')
        if query(seeded_socket, 'retirement_two_hop', 'retirement_seeded', 'SELECT format_version FROM pgjobdb.installation') != b'9\n':
            raise RuntimeError('restored older-format marker differs')
        seeded_bytes = (root / 'seeded-shared' / 'artifact').read_bytes()
        if seeded_bytes != (root / 'seeded-restored-shared' / 'artifact').read_bytes():
            raise RuntimeError('restored older-format shared bytes differ')
        print(f'Matched pre-upgrade format 9 OID, closed admission, job identities, pending exact wait and shared SHA-256 {hashlib.sha256(seeded_bytes).hexdigest()}.', flush=True)
        execute([tests, '-test.v', '-test.run=^TestOfflineRetirementCommitRecovery$'], env=env)

        catalog_query = "SELECT oid,datname,datallowconn FROM pg_database WHERE datname='retirement_fixture'"
        catalog = control(socket, catalog_query)
        if not catalog.endswith(b'|retirement_fixture|f\n'):
            raise RuntimeError('writer admission unexpectedly reopened')
        start(root / 'direct-restored', direct_socket)
        if catalog != control(direct_socket, catalog_query):
            raise RuntimeError('pre-upgrade format 17 OID or admission differs')
        control(direct_socket, 'ALTER DATABASE retirement_fixture ALLOW_CONNECTIONS true')
        direct_shared = root / 'direct-restored-shared'
        manifest = shared_manifest(shared)
        if len(manifest) < 2 or manifest != shared_manifest(direct_shared):
            raise RuntimeError('restored format 17 shared manifest differs or lacks a job artifact')
        execute([frozen, '-test.v', '-test.run=^TestPrepareFrozenFormat17Fixture$'], env=dict(
            env, FIXTURE_DSN=f'host={direct_socket} port=55439 dbname=retirement_fixture user=retirement_writer sslmode=disable',
            FIXTURE_ACTION='read-artifact', FIXTURE_ARTIFACT_STORE=str(direct_shared / 'blobs')))
        print(f'Pre-upgrade format 17 restored shared manifest: {manifest}', flush=True)
        artifact = shared / 'artifact'
        copied = root / 'restored-shared'
        shutil.copytree(shared, copied)
        restored = physical_copy(root, 'restored')
        start(restored, restore_socket)
        if catalog != control(restore_socket, catalog_query):
            raise RuntimeError('restored PostgreSQL database identity or admission changed')
        for sock in (socket, restore_socket):
            control(sock, 'ALTER DATABASE retirement_fixture ALLOW_CONNECTIONS true')
        expected, actual = snapshot(socket), snapshot(restore_socket)
        if expected != actual or b'"target_format": 18' not in actual:
            raise RuntimeError('restored PostgreSQL marker or staged commit witness differs')
        if artifact.read_bytes() != (copied / 'artifact').read_bytes():
            raise RuntimeError('restored shared-store bytes differ')
        print('Matched restored admission, database OID, marker, staged commit witness, and shared bytes.', flush=True)
    finally:
        for data in reversed(running):
            if (data / 'postmaster.pid').exists():
                execute([tools['pg_ctl'], '-D', data, '-w', 'stop'], server_user=True)


if __name__ == '__main__':
    if sys.argv[1] == 'checkpoint':
        checkpoint(Path(sys.argv[2]), sys.argv[3])
    else:
        rehearse(*map(Path, sys.argv[1:]))
