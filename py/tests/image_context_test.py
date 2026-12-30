"""The build context the SDK uploads for a Dockerfile image: what goes in, as
what, and what is refused before anything is sent."""

from __future__ import annotations

import os
import shutil
import stat
import tarfile
import tempfile
import time
import unittest
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest import mock

from thunder_sandbox import image as image_module
from thunder_sandbox._common.exceptions import InvalidRequestError
from thunder_sandbox.image import Image, _create_canonical_build_context


class ContextTestCase(unittest.TestCase):
    def setUp(self) -> None:
        base = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, base, True)
        self.root = base / "context"
        self.root.mkdir()
        self.artifacts = base / "artifacts"
        (self.root / "Dockerfile").write_text("FROM scratch\n")

    def build(self) -> image_module._CanonicalBuildContext:
        context = _create_canonical_build_context(self.root, self.artifacts)
        self.addCleanup(context.close)
        return context

    def members(self) -> dict[str, tarfile.TarInfo]:
        with tarfile.open(self.build().archive_path) as archive:
            return {member.name: member for member in archive.getmembers()}


class ModeTest(ContextTestCase):
    @unittest.skipUnless(os.name == "posix", "needs POSIX permission bits")
    def test_a_file_keeps_whether_it_is_executable(self) -> None:
        script = self.root / "entrypoint.sh"
        script.write_text("#!/bin/sh\n")
        script.chmod(0o700)
        data = self.root / "data.txt"
        data.write_text("x")
        data.chmod(0o600)
        members = self.members()
        self.assertEqual(members["entrypoint.sh"].mode, 0o755)
        self.assertEqual(members["data.txt"].mode, 0o644)
        self.assertEqual(members["Dockerfile"].mode, 0o644)

    @unittest.skipUnless(os.name == "posix", "needs POSIX permission bits")
    def test_the_archive_is_the_same_whatever_the_other_permission_bits(self) -> None:
        script = self.root / "run.sh"
        script.write_text("#!/bin/sh\n")
        script.chmod(0o755)
        first = self.build().context_hash
        script.chmod(0o700)
        self.assertEqual(self.build().context_hash, first)
        script.chmod(0o644)
        self.assertNotEqual(self.build().context_hash, first)


class DirectoryTest(ContextTestCase):
    def test_an_empty_directory_is_archived(self) -> None:
        (self.root / "empty").mkdir()
        (self.root / "nested" / "deeper").mkdir(parents=True)
        members = self.members()
        for name in ("empty", "nested", "nested/deeper"):
            with self.subTest(name=name):
                self.assertTrue(members[name].isdir())
                self.assertEqual(members[name].mode, 0o755)

    def test_an_excluded_directory_is_left_out_but_a_kept_file_inside_is_not(self) -> None:
        (self.root / "build").mkdir()
        (self.root / "build" / "keep.txt").write_text("k")
        (self.root / "build" / "drop.txt").write_text("d")
        (self.root / ".dockerignore").write_text("build\n!build/keep.txt\n")
        members = self.members()
        self.assertNotIn("build", members)
        self.assertIn("build/keep.txt", members)
        self.assertNotIn("build/drop.txt", members)

    def test_entries_are_in_name_order_parents_first(self) -> None:
        (self.root / "a" / "b").mkdir(parents=True)
        (self.root / "a" / "b" / "c.txt").write_text("c")
        (self.root / "a-b").write_text("x")
        with tarfile.open(self.build().archive_path) as archive:
            names = archive.getnames()
        self.assertEqual(names, sorted(names))
        self.assertLess(names.index("a"), names.index("a/b"))
        self.assertLess(names.index("a/b"), names.index("a/b/c.txt"))


class IgnorePatternTest(ContextTestCase):
    def write(self, *names: str) -> None:
        for name in names:
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(name)

    def test_a_pattern_is_cleaned_as_docker_cleans_it(self) -> None:
        self.write(".env", "node_modules/a.js", "build/out/x", "app/main.py")
        for pattern, excluded in (
            ("./.env", ".env"),
            ("app/../.env", ".env"),
            ("./node_modules", "node_modules/a.js"),
            ("build//out", "build/out/x"),
        ):
            with self.subTest(pattern=pattern):
                (self.root / ".dockerignore").write_text(pattern + "\n")
                members = self.members()
                self.assertNotIn(excluded, members)
                self.assertIn("app/main.py", members)

    def test_an_exception_is_cleaned_too(self) -> None:
        self.write(".env", "app/main.py")
        (self.root / ".dockerignore").write_text("*\n!./app\n")
        members = self.members()
        self.assertIn("app/main.py", members)
        self.assertNotIn(".env", members)

    def test_a_wildcard_exception_enters_excluded_directories(self) -> None:
        self.write("app/x.py", "app/sub/y.py", "app/data.bin")
        (self.root / ".dockerignore").write_text("*\n!**/*.py\n")
        members = self.members()
        self.assertIn("app/x.py", members)
        self.assertIn("app/sub/y.py", members)
        self.assertNotIn("app/data.bin", members)
        self.assertNotIn("app", members)

    def test_an_exception_starting_with_a_wildcard_reaches_a_nested_file(self) -> None:
        self.write("app/requirements.txt", "app/other.txt")
        (self.root / ".dockerignore").write_text("*\n!*/requirements.txt\n")
        members = self.members()
        self.assertIn("app/requirements.txt", members)
        self.assertNotIn("app/other.txt", members)

    def test_an_exception_with_a_slash_in_a_class_does_not_crash(self) -> None:
        self.write("app/x.py", "app/y.txt")
        for pattern in ("[]a/b[c]", "[!]a/b[c]"):
            with self.subTest(pattern=pattern):
                (self.root / ".dockerignore").write_text(f"*\n!{pattern}\n")
                self.assertNotIn("app/y.txt", self.members())

    def test_an_excluded_directory_no_exception_reaches_is_not_walked(self) -> None:
        self.write("node_modules/a.py", "app/x.py")
        (self.root / ".dockerignore").write_text("node_modules\napp\n!app/*.py\n")
        walked: list[str] = []
        real_walk = os.walk

        def walk(*args: Any, **kwargs: Any) -> Iterator[tuple[str, list[str], list[str]]]:
            for entry in real_walk(*args, **kwargs):
                walked.append(Path(entry[0]).name)
                yield entry

        with mock.patch.object(image_module.os, "walk", walk):
            members = self.members()
        self.assertIn("app/x.py", members)
        self.assertIn("app", walked)
        self.assertNotIn("node_modules", walked)


class SymlinkTest(ContextTestCase):
    def test_a_link_inside_the_context_is_archived_as_a_link(self) -> None:
        (self.root / "v2").mkdir()
        (self.root / "v2" / "app.py").write_text("print()")
        (self.root / "current").symlink_to("v2")
        (self.root / "v2" / "main.py").symlink_to("app.py")
        (self.root / "dangling").symlink_to("not-there")
        members = self.members()
        for name, target in (("current", "v2"), ("v2/main.py", "app.py"), ("dangling", "not-there")):
            with self.subTest(name=name):
                self.assertTrue(members[name].issym())
                self.assertEqual(members[name].linkname, target)
        # A link to a directory is not followed: its contents appear once.
        self.assertNotIn("current/app.py", members)

    def test_a_link_out_of_the_context_is_refused(self) -> None:
        for target in ("../outside", "/etc/passwd", "sub/../../outside"):
            with self.subTest(target=target):
                link = self.root / "link"
                link.unlink(missing_ok=True)
                link.symlink_to(target)
                with self.assertRaisesRegex(InvalidRequestError, "points outside the context"):
                    self.build()

    def test_an_ignored_link_is_not_checked(self) -> None:
        (self.root / "link").symlink_to("/etc/passwd")
        (self.root / ".dockerignore").write_text("link\n")
        self.assertNotIn("link", self.members())

    def test_a_linked_dockerfile_is_refused(self) -> None:
        (self.root / "Dockerfile.real").write_text("FROM scratch\n")
        (self.root / "Dockerfile").unlink()
        (self.root / "Dockerfile").symlink_to("Dockerfile.real")
        with self.assertRaisesRegex(InvalidRequestError, "not a link"):
            Image.from_dockerfile(self.root)
        with self.assertRaisesRegex(InvalidRequestError, "not a link"):
            self.build()


class LimitTest(ContextTestCase):
    def test_too_many_entries_are_refused_before_archiving(self) -> None:
        for index in range(3):
            (self.root / f"f{index}").write_text("x")
        with mock.patch.object(image_module, "MAX_BUILD_CONTEXT_ENTRIES", 3), \
                self.assertRaisesRegex(InvalidRequestError, "more than 3"):
            self.build()
        self.assertEqual(list(self.artifacts.glob("*.tar")), [])

    def test_a_file_that_shrinks_while_archived_is_an_invalid_request(self) -> None:
        (self.root / "data").write_text("1234")
        real_fstat = os.fstat

        def claims_more(fd: int) -> os.stat_result:
            result = list(real_fstat(fd))
            result[stat.ST_SIZE] += 100
            return os.stat_result(result)

        with mock.patch.object(image_module.os, "fstat", claims_more), \
                self.assertRaisesRegex(InvalidRequestError, "changed while being archived"):
            self.build()
        self.assertEqual(list(self.artifacts.glob("*.tar")), [])


class StaleArchiveTest(ContextTestCase):
    def test_archives_left_a_day_ago_are_removed(self) -> None:
        self.artifacts.mkdir()
        old = self.artifacts / "thunder-build-context-old.tar"
        fresh = self.artifacts / "thunder-build-context-fresh.tar"
        other = self.artifacts / "unrelated.tar"
        for path in (old, fresh, other):
            path.write_bytes(b"x")
        day_ago = time.time() - 25 * 60 * 60
        os.utime(old, (day_ago, day_ago))
        os.utime(other, (day_ago, day_ago))
        self.build()
        self.assertFalse(old.exists())
        self.assertTrue(fresh.exists())
        self.assertTrue(other.exists())


class RegistryTest(unittest.TestCase):
    def test_credentials_are_checked_as_for_a_dockerfile(self) -> None:
        with self.assertRaisesRegex(InvalidRequestError, "must be strings"):
            Image.from_registry("python:3.12", username=1, password="p")  # type: ignore[arg-type]
        with self.assertRaisesRegex(InvalidRequestError, "size limit"):
            Image.from_registry("python:3.12", username="u", password="p" * 8193)
        with self.assertRaisesRegex(InvalidRequestError, "cannot be empty"):
            Image.from_registry("python:3.12", username="", password="p")
        Image.from_registry("python:3.12", username="u", password="p" * 8192)

    def test_a_reference_longer_than_the_api_takes_is_refused(self) -> None:
        with self.assertRaisesRegex(InvalidRequestError, "longer than 2048"):
            Image.from_registry("r.io/" + "a" * 2044)
        Image.from_registry("r.io/" + "a" * 2043)


if __name__ == "__main__":
    unittest.main()
