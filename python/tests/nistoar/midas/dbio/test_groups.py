import os, json, pdb, logging, time
from pathlib import Path
import unittest as test

from collections.abc import Mapping
from abc import ABC, abstractmethod
from typing import List, Iterator

from nistoar.midas.dbio import inmem, base

class TestGroup(test.TestCase):

    def setUp(self):
        self.cfg = {
            "group_id_minting": {
                "default_shoulder": {
                    "public": "grp0"
                },
                "allowed_shoulders": {
                    "public": ["grp0", "grp1"]
                }
            }
        }
        self.user = "nist0:ava1"
        self.fact = inmem.InMemoryDBClientFactory(self.cfg)
        self.cli = self.fact.create_client(base.DMP_PROJECTS, {}, self.user)
        self.rec = base.Group({"id": "g:ava1:friends", "name": "friends", "owner": self.user}, self.cli)

    def test_ctor(self):
        self.assertIs(self.rec._cli, self.cli)
        self.assertEqual(self.rec.id, "g:ava1:friends")
        self.assertEqual(self.rec.owner, self.user)
        self.assertTrue(self.rec.acls, base.ACLs)
        self.assertIs(self.rec._data['acls'], self.rec.acls._perms)
        self.assertEqual(self.rec.acls._perms, {
            base.ACLs.READ:   [self.rec.owner],
            base.ACLs.WRITE:  [self.rec.owner],
            base.ACLs.ADMIN:  [self.rec.owner],
            base.ACLs.DELETE: [self.rec.owner]
        })

        self.assertEqual(self.rec.validate(), [])

    def test_add_remove(self):
        self.assertEqual(list(self.rec.iter_members()), [])
        self.assertTrue(not self.rec.is_member("bob"))
        self.assertTrue(not self.rec.is_member("tony"))
        self.assertTrue(not self.rec.is_member("alice"))
        self.assertFalse(self.rec.is_member("wart"))

        self.rec.add_member("alice", "bob", "tony")
        self.assertEqual(list(self.rec.iter_members()), ["alice", "bob", "tony"])

        self.assertTrue(self.rec.is_member("bob"))
        self.assertTrue(self.rec.is_member("tony"))
        self.assertTrue(self.rec.is_member("alice"))
        self.assertFalse(self.rec.is_member("wart"))

        self.rec.remove_member("tony", "alice")
        self.assertEqual(list(self.rec.iter_members()), ["bob"])

    def test_save(self):
        self.assertEqual(list(self.rec.iter_members()), [])
        self.rec.add_member("alice", "bob", "tony")
        self.assertEqual(list(self.rec.iter_members()), ["alice", "bob", "tony"])

        # make sure the database has the old membership (group doesn't exist yet)
        self.assertNotIn("g:ava1:friends", self.fact._db[base.GROUPS_COLL])

        self.rec.save()
        self.assertEqual(self.fact._db[base.GROUPS_COLL]["g:ava1:friends"]['members'],
                         ["alice", "bob", "tony"])
        
        self.rec.remove_member("alice")
        self.assertEqual(list(self.rec.iter_members()), ["bob", "tony"])
        self.assertEqual(self.fact._db[base.GROUPS_COLL]["g:ava1:friends"]['members'],
                         ["alice", "bob", "tony"])

        self.rec.save()
        self.assertEqual(self.fact._db[base.GROUPS_COLL]["g:ava1:friends"]['members'],
                         ["bob", "tony"])

    def test_authorized(self):
        self.assertTrue(self.rec.authorized(base.ACLs.READ))
        self.assertTrue(self.rec.authorized(base.ACLs.WRITE))
        self.assertTrue(self.rec.authorized(base.ACLs.ADMIN))
        self.assertTrue(self.rec.authorized(base.ACLs.DELETE))
        self.assertTrue(self.rec.authorized([base.ACLs.READ, base.ACLs.WRITE]))
        self.assertTrue(self.rec.authorized(base.ACLs.OWN))
        self.assertFalse(self.rec.authorized(base.ACLs.ADMIN, "gary"))
        self.assertFalse(self.rec.authorized(base.ACLs.DELETE, "gary"))
        self.assertFalse(self.rec.authorized([base.ACLs.READ, base.ACLs.WRITE], "gary"))

    def test_deactivate(self):
        self.assertFalse(self.rec.deactivated)
        self.rec.save()
        self.assertTrue(self.cli.groups.name_exists("friends"))
        self.assertTrue(self.rec.deactivate())
        self.assertFalse(self.rec.deactivate())
        self.rec.save()
        self.assertFalse(not self.rec.deactivated)
        self.assertTrue(self.cli.groups.name_exists("friends"))
        self.assertTrue(self.rec.reactivate())
        self.assertFalse(self.rec.reactivate())
        self.assertFalse(self.rec.deactivated)
        self.rec.save()
        self.assertTrue(self.cli.groups.name_exists("friends"))
        
class TestDBGroups(test.TestCase):

    def setUp(self):
        self.cfg = {
            "group_id_minting": {
                "default_shoulder": {
                    "public": "grp0"
                },
                "allowed_shoulders": {
                    "public": ["grp0", "grp1"]
                }
            }
        }
        self.user = "nist0:ava1"
        self.fact = inmem.InMemoryDBClientFactory(self.cfg)
        self.cli = self.fact.create_client(base.DMP_PROJECTS, {}, self.user)
        self.dbg = self.cli.groups

    def test_ctor(self):
        self.assertTrue(isinstance(self.dbg, base.DBGroups))
        self.assertEqual(self.dbg._cli, self.cli)
        self.assertEqual(self.dbg._shldr, base.DEF_GROUPS_SHOULDER)

    def test_mint_id(self):
        with self.assertRaises(base.NotAuthorized):
            self.assertEqual(self.dbg._mint_id("a", "b", "c"), "a:c:b")
        self.assertEqual(self.dbg._mint_id("grp0", "b", "c"), "grp0:c:b")
            
    def test_create_group(self):
        # group does not exist yet
        id = "grp0:nist0:ava1:enemies"
        self.assertNotIn(id, self.fact._db[base.GROUPS_COLL])
        
        grp = self.dbg.create_group("enemies")
        self.assertEqual(grp.name, "enemies")
        self.assertEqual(grp.owner, self.user)
        self.assertEqual(grp.id, id)
        self.assertTrue(grp.is_member(self.user))
        self.assertGreater(grp.created, 0)
        self.assertLess(grp.created, time.time())
        self.assertGreaterEqual(grp.modified, grp.created)

        self.assertTrue(grp.authorized(base.ACLs.OWN))

        # group record was saved to db
        self.assertIn(id, self.fact._db[base.GROUPS_COLL])

        with self.assertRaises(base.AlreadyExists):
            grp = self.dbg.create_group("enemies")

        with self.assertRaises(base.NotAuthorized):
            grp = self.dbg.create_group("friends", "alice")

        self.cli._cfg['superusers'] = [self.user]
        grp = self.dbg.create_group("friends", "alice")
        self.assertEqual(grp.name, "friends")
        self.assertEqual(grp.owner, "alice")
        self.assertEqual(grp.id, "grp0:alice:friends")
        self.assertTrue(grp.is_member("alice"))
        self.assertTrue(not grp.is_member(self.user))

    def test_create_group_requested_shoulder(self):
        grp = self.dbg.create_group("collaborators", shoulder="grp1")

        self.assertEqual(grp.name, "collaborators")
        self.assertEqual(grp.owner, self.user)
        self.assertEqual(grp.id, "grp1:nist0:ava1:collaborators")
        self.assertIn(grp.id, self.fact._db[base.GROUPS_COLL])

    def test_get(self):
        self.assertIsNone(self.dbg.get("grp0:nist0:ava1:friends"))
        self.assertIsNone(self.dbg.get("grp0:nist0:ava1:enemies"))
        with self.assertRaises(KeyError):
            self.dbg["grp0:nist0:ava1:friends"]
        self.assertTrue(not self.dbg.exists("grp0:nist0:ava1:friends"))
        self.assertTrue(not self.dbg.exists("grp0:nist0:ava1:enemies"))
        
        self.dbg.create_group("friends")
        self.dbg.create_group("enemies")
        self.assertTrue(self.dbg.exists("grp0:nist0:ava1:friends"))
        self.assertTrue(self.dbg.exists("grp0:nist0:ava1:enemies"))

        grp = self.dbg.get("grp0:nist0:ava1:friends")
        self.assertEqual(grp.id, "grp0:nist0:ava1:friends")
        self.assertEqual(grp.name, "friends")
        self.assertEqual(grp.owner, "nist0:ava1")
        grp = self.dbg.get("grp0:nist0:ava1:enemies")
        self.assertEqual(grp.id, "grp0:nist0:ava1:enemies")
        self.assertEqual(grp.name, "enemies")
        self.assertEqual(grp.owner, "nist0:ava1")
        grp = self.dbg["grp0:nist0:ava1:enemies"]
        self.assertEqual(grp.id, "grp0:nist0:ava1:enemies")
        self.assertEqual(grp.name, "enemies")
        self.assertEqual(grp.owner, "nist0:ava1")

    def test_get_by_name(self):
        self.assertIsNone(self.dbg.get_by_name("friends"))
        self.assertIsNone(self.dbg.get_by_name("enemies"))
        
        self.dbg.create_group("friends")
        self.dbg.create_group("enemies")

        grp = self.dbg.get_by_name("friends")
        self.assertEqual(grp.id, "grp0:nist0:ava1:friends")
        self.assertEqual(grp.name, "friends")
        self.assertEqual(grp.owner, "nist0:ava1")
        grp = self.dbg.get_by_name("enemies", self.user)
        self.assertEqual(grp.id, "grp0:nist0:ava1:enemies")
        self.assertEqual(grp.name, "enemies")
        self.assertEqual(grp.owner, "nist0:ava1")
        self.assertGreater(grp.created, 0)
        self.assertGreaterEqual(grp.modified, grp.created)

        self.assertIsNone(self.dbg.get_by_name("friends", "alice"))

        self.cli._cfg['superusers'] = [self.user]
        grp = self.dbg.create_group("friends", "alice")
        grp = self.dbg.get_by_name("friends", "alice")
        self.assertEqual(grp.id, "grp0:alice:friends")
        self.assertEqual(grp.name, "friends")
        self.assertEqual(grp.owner, "alice")

    def test_delete(self):
        self.assertIsNone(self.dbg.get("grp0:nist0:ava1:friends"))
        self.assertIsNone(self.dbg.get("grp0:nist0:ava1:enemies"))
        with self.assertRaises(KeyError):
            self.dbg["grp0:nist0:ava1:friends"]
        self.assertTrue(not self.dbg.exists("grp0:nist0:ava1:friends"))
        self.assertTrue(not self.dbg.exists("grp0:nist0:ava1:enemies"))
        
        self.dbg.create_group("friends")
        self.dbg.create_group("enemies")

        self.assertIsNotNone(self.dbg.get("grp0:nist0:ava1:friends"))
        grp = self.dbg.get("grp0:nist0:ava1:enemies")
        self.assertIsNotNone(grp)
        self.assertTrue(self.dbg.exists("grp0:nist0:ava1:friends"))
        self.assertTrue(self.dbg.exists("grp0:nist0:ava1:enemies"))

        self.dbg.delete_group(grp.id)
        self.assertIsNotNone(self.dbg.get("grp0:nist0:ava1:friends"))
        self.assertIsNone(self.dbg.get("grp0:nist0:ava1:enemies"))
        self.assertTrue(not self.dbg.exists("grp0:nist0:ava1:enemies"))
        self.assertTrue(self.dbg.exists("grp0:nist0:ava1:friends"))
        
        grp.save()
        self.assertTrue(self.dbg.exists("grp0:nist0:ava1:enemies"))
        self.assertTrue(self.dbg.exists("grp0:nist0:ava1:friends"))
        self.assertGreater(grp.modified, grp.created)

    def test_select_for_user(self):
        owned = self.dbg.create_group("owned")
        owned.remove_member(self.user)
        owned.save()
        owner_member = self.dbg.create_group("owner-member")

        other_cli = self.fact.create_client(base.DMP_PROJECTS, {}, "alice")
        shared = other_cli.groups.create_group("shared")
        shared.add_member(self.user)
        shared.save()
        other_cli.groups.create_group("unrelated")
        indirect = other_cli.groups.create_group("indirect")
        indirect.add_member(shared.id)
        indirect.save()

        matches = list(self.dbg.select_for_user(self.user))
        self.assertTrue(all(isinstance(group, base.Group) for group in matches))
        self.assertCountEqual(
            [group.id for group in matches],
            [owned.id, owner_member.id, shared.id]
        )

    def test_select_for_user_excludes_deactivated(self):
        active = self.dbg.create_group("active")
        deactivated = self.dbg.create_group("deactivated")
        deactivated.deactivate()
        deactivated.save()

        other_cli = self.fact.create_client(base.DMP_PROJECTS, {}, "alice")
        shared = other_cli.groups.create_group("deactivated-shared")
        shared.add_member(self.user)
        shared.deactivate()
        shared.save()

        self.assertEqual(
            [group.id for group in self.dbg.select_for_user(self.user)],
            [active.id]
        )

    def test_select_for_user_empty(self):
        self.dbg.create_group("unrelated")
        self.assertEqual(list(self.dbg.select_for_user("alice")), [])

    def test_select_ids_for_user(self):
        for s in "abcdefghijklmnopqrstuvwxyz":
            self.dbg.create_group("group-"+s)

        ns = "grp0:nist0:ava1:group-"
        for s in "rlp":
            grp = self.dbg.get(ns+s)
            grp.add_member("ray")
            grp.save()
        for s in "abtp":
            grp = self.dbg.get(ns+s)
            grp.add_member("alice")
            grp.save()

        self.assertTrue(self.dbg.get(ns+"r").is_member("ray"))
        self.assertTrue(self.dbg.get(ns+"b").is_member("alice"))
        self.assertTrue(self.dbg.get(ns+"p").is_member("ray"))
        self.assertTrue(self.dbg.get(ns+"p").is_member("alice"))

        # no recursive resolving needed
        matches = list(self.dbg.select_ids_for_user("ray"))
        self.assertIn(ns+"r", matches)
        self.assertIn(ns+"l", matches)
        self.assertIn(ns+"p", matches)
        self.assertIn(base.PUBLIC_GROUP, matches)
        self.assertEqual(len(matches), 4)

        matches = list(self.dbg.select_ids_for_user("alice"))
        self.assertIn(ns+"a", matches)
        self.assertIn(ns+"b", matches)
        self.assertIn(ns+"t", matches)
        self.assertIn(ns+"p", matches)
        self.assertIn(base.PUBLIC_GROUP, matches)
        self.assertEqual(len(matches), 5)

        # one-level recursive resolving
        grp = self.dbg.get(ns+"b")
        grp.add_member(ns+"l")
        grp.save()
        matches = list(self.dbg.select_ids_for_user("ray"))
        self.assertIn(ns+"r", matches)
        self.assertIn(ns+"l", matches)
        self.assertIn(ns+"p", matches)
        self.assertIn(ns+"b", matches)
        self.assertIn(base.PUBLIC_GROUP, matches)
        self.assertEqual(len(matches), 5)

        matches = list(self.dbg.select_ids_for_user("alice"))
        self.assertIn(ns+"a", matches)
        self.assertIn(ns+"b", matches)
        self.assertIn(ns+"t", matches)
        self.assertIn(ns+"p", matches)
        self.assertIn(base.PUBLIC_GROUP, matches)
        self.assertEqual(len(matches), 5)

        # two-level recursive resolving
        grp = self.dbg.get(ns+"l")
        grp.add_member(ns+"t")
        grp.save()
        grp = self.dbg.get(ns+"t")
        grp.add_member("gary")
        grp.save()
        matches = list(self.dbg.select_ids_for_user("gary"))
        self.assertIn(ns+"b", matches)
        self.assertIn(ns+"l", matches)
        self.assertIn(ns+"t", matches)
        self.assertIn(base.PUBLIC_GROUP, matches)
        self.assertEqual(len(matches), 4)

    def test_select_for_user_with_shoulder_filter(self):
        # two groups owned by self.user
        g1 = self.dbg.create_group("team-a")
        g2 = self.dbg.create_group("team-b")

        # one group created by another user, with self.user added as member
        other_cli = self.fact.create_client(base.DMP_PROJECTS, self.cfg, "other-user")
        g3 = other_cli.groups.create_group("other-team")
        g3.add_member(self.user)
        g3.save()

        results = list(self.dbg.select_for_user(self.user))
        ids = [g.id for g in results]
        self.assertIn(g1.id, ids)
        self.assertIn(g2.id, ids)
        self.assertIn(g3.id, ids)   # member but not owner
        self.assertEqual(len(ids), 3)  # no duplicates

        # filtering by shoulder should keep only matching group IDs
        g4 = self.dbg.create_group("team-c", shoulder="grp1")
        results = list(self.dbg.select_for_user(self.user, "grp0"))
        ids = [g.id for g in results]
        self.assertIn(g1.id, ids)
        self.assertIn(g2.id, ids)
        self.assertIn(g3.id, ids)
        self.assertNotIn(g4.id, ids)
        self.assertEqual(len(ids), 3)

        results = list(self.dbg.select_for_user(self.user, "grp1"))
        ids = [g.id for g in results]
        self.assertEqual(ids, [g4.id])

        # user with no groups sees nothing
        stranger_cli = self.fact.create_client(base.DMP_PROJECTS, self.cfg, "stranger")
        results = list(stranger_cli.groups.select_for_user("stranger"))
        self.assertEqual(len(results), 0)


class MockPeopleService(base.PeopleService):
    def __init__(self, staffdata):
        self._data = staffdata

    def get_person_by_eid(self, eid):
        return self._data.get(eid, None)

    def OUs(self) -> List[Mapping]:
        return []

    def divs(self) -> List[Mapping]:
        return []

    def groups(self) -> List[Mapping]:
        return []

    def select_orgs(self, filter: Mapping, like: List[str] = None, orgtype: str = None) -> List[Mapping]:
        return []

    def select_people(self, filter: Mapping, like: List[str] = None) -> List[Mapping]:
        return []

    def get_person(self, id: int) -> Mapping:
        return {}

    def get_org(self, id: int) -> Mapping:
        return {}


class TestVirtualGroups(test.TestCase):
    def setUp(self):
        # user with no PeopleService by default:
        self.fact = inmem.InMemoryDBClientFactory({})
        self.user = "nist0:ava1"
        self.clientcfg = {
            "project_id_minting": {
                "default_shoulder": { "public": "pdr0" }
            },
            "group_id_minting": {
                "default_shoulder": { "public": "grp0" }
            }
        }
        # no peopleService given means no virtual groups
        self.cli = self.fact.create_client(base.DMP_PROJECTS, self.clientcfg, self.user)

    def test_all_groups_for_noPeopleService(self):
        # Should always return whatever is in the DB and PUBLIC_GROUP
        # The user is "nist0:ava1"
        # If we never add that user to any group, we only see PUBLIC_GROUP
        matches = self.cli.all_groups_for(self.user)
        self.assertIn(base.PUBLIC_GROUP, matches)
        self.assertEqual(len(matches), 1)
        # create a group with member nist0:ava1
        g = self.cli.groups.create_group("mygrp")
        g.add_member(self.user)
        g.save()

        matches = self.cli.all_groups_for(self.user)
        self.assertIn(base.PUBLIC_GROUP, matches)
        self.assertIn(g.id, matches)
        self.assertEqual(len(matches), 2)

    def test_recache_user_groups_noPeopleService(self):
        self.cli.recache_user_groups()
        self.assertIn(base.PUBLIC_GROUP, self.cli.user_groups)
        self.assertEqual(len(self.cli.user_groups), 1)

        g = self.cli.groups.create_group("mygrp")
        g.add_member(self.user)
        g.save()

        self.cli.recache_user_groups()
        self.assertIn(base.PUBLIC_GROUP, self.cli.user_groups)
        self.assertIn(g.id, self.cli.user_groups)
        self.assertEqual(len(self.cli.user_groups), 2)

    def test_all_groups_for_withMockPeopleService(self):
        staffdata = {
            "nist0:ava1": {
                "ouOrgID": "728",
                "divisionOrgID": "730",
            },
            "nist0:alice": {
                "groupOrgID": "999",
            },
        }
        pplsvc = MockPeopleService(staffdata)
        newcli = self.fact.create_client(base.DMP_PROJECTS, self.clientcfg, self.user)
        newcli._peopsvc = pplsvc

        matches = newcli.all_groups_for("nist0:ava1")
        self.assertIn(base.PUBLIC_GROUP, matches)
        self.assertIn("nistou:728", matches)
        self.assertIn("nistdiv:730", matches)
        self.assertEqual(len(matches), 3)

        matches = newcli.all_groups_for("nist0:alice")
        self.assertIn(base.PUBLIC_GROUP, matches)
        self.assertIn("nistgrp:999", matches)
        self.assertEqual(len(matches), 2)

        matches = newcli.all_groups_for("nist0:bob")
        self.assertIn(base.PUBLIC_GROUP, matches)
        self.assertEqual(len(matches), 1)

    def test_recache_user_groups_withMockPeopleService(self):
        staffdata = {
            "nist0:ava1": {
                "ouOrgID": "728",
                "divisionOrgID": "730",
            },
            "nist0:alice": {
                "groupOrgID": "999",
            },
        }
        pplsvc = MockPeopleService(staffdata)
        newcli = self.fact.create_client(base.DMP_PROJECTS, self.clientcfg, self.user)
        newcli._peopsvc = pplsvc

        newcli.recache_user_groups()
        self.assertIn(base.PUBLIC_GROUP, newcli.user_groups)
        self.assertIn("nistou:728", newcli.user_groups)
        self.assertIn("nistdiv:730", newcli.user_groups)
        self.assertEqual(len(newcli.user_groups), 3)

        g = newcli.groups.create_group("mygrp")
        g.add_member(self.user)
        g.save()

        newcli.recache_user_groups()
        self.assertIn(g.id, newcli.user_groups)
        self.assertIn("nistou:728", newcli.user_groups)
        self.assertIn("nistdiv:730", newcli.user_groups)
        self.assertIn(base.PUBLIC_GROUP, newcli.user_groups)
        self.assertEqual(len(newcli.user_groups), 4)

        del staffdata["nist0:ava1"]  # user no longer in staff directory
        newcli.recache_user_groups()
        self.assertIn(base.PUBLIC_GROUP, newcli.user_groups)
        self.assertIn(g.id, newcli.user_groups)
        self.assertEqual(len(newcli.user_groups), 2)

    def test_authorized_via_virtual_group(self):
        # Grant read access to a virtual group ID (nistou:728).
        # A user whose NSD entry maps to ouOrgID 728 should pass authorized(),
        # while a user in a different OU and a user absent from NSD should not.
        staffdata = {
            "nist0:ava1": {
                "ouOrgID": "728",
                "divisionOrgID": "730",
            },
            "nist0:bob": {
                "groupOrgID": "999",
            },
        }
        pplsvc = MockPeopleService(staffdata)
        cli = self.fact.create_client(base.DMP_PROJECTS, self.clientcfg, "alice")
        cli._peopsvc = pplsvc

        prec = cli.create_record("shared-record", "pdr0")
        prec.acls.grant_perm_to(base.ACLs.READ, "nistou:728")
        prec.save()

        # ava1 belongs to nistou:728 — read access granted
        self.assertTrue(prec.authorized(base.ACLs.READ, "nist0:ava1"))
        # bob is in nistgrp:999, not nistou:728 — no read access
        self.assertFalse(prec.authorized(base.ACLs.READ, "nist0:bob"))
        # gary is not in NSD at all — no read access
        self.assertFalse(prec.authorized(base.ACLs.READ, "gary"))

        # grant write via nistdiv — ava1 is also in nistdiv:730
        prec.acls.grant_perm_to(base.ACLs.WRITE, "nistdiv:730")
        prec.save()
        self.assertTrue(prec.authorized(base.ACLs.WRITE, "nist0:ava1"))
        self.assertFalse(prec.authorized(base.ACLs.WRITE, "nist0:bob"))


if __name__ == '__main__':
    test.main()
