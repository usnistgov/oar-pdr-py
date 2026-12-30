import unittest as test

from nistoar.midas.dbio import inmem, base
from nistoar.midas.dbio import status as mstatus


class RecordingNotifier:
    """stands in for the websocket broadcaster, keeping what it was asked to send"""
    def __init__(self):
        self.messages = []

    def notify(self, message):
        self.messages.append(message)


class FailingNotifier:
    def notify(self, message):
        raise RuntimeError("the websocket server is down")


class TestRecordNotifications(test.TestCase):

    def setUp(self):
        self.cfg = {
            "project_id_minting": {
                "default_shoulder": {"public": "mds3"}
            }
        }
        self.user = "nist0:ava1"
        self.fact = inmem.InMemoryDBClientFactory(self.cfg)
        self.cli = self.fact.create_client(base.DAP_PROJECTS, {}, self.user)
        self.notifier = RecordingNotifier()
        self.cli.notifier = self.notifier

    def test_notify_state_change(self):
        rec = self.cli.create_record("My Record")
        rec._notify_state_change("goobed")
        self.assertEqual(len(self.notifier.messages), 2)
        fields = self.notifier.messages[-1].split(",")
        self.assertEqual(fields[0], "proj-status")
        self.assertEqual(fields[1], "dap")
        self.assertEqual(fields[2], rec.id)
        self.assertEqual(fields[3], "goobed")
        self.assertEqual(fields[4], "My Record")

    def test_notify_on_delete(self):
        rec = self.cli.create_record("My Record")

        self.cli.delete_record(rec.id)

        self.assertEqual(len(self.notifier.messages), 2)
        fields = self.notifier.messages[-1].split(",")
        self.assertEqual(fields[0], "proj-status")
        self.assertEqual(fields[1], "dap")
        self.assertEqual(fields[2], rec.id)
        self.assertEqual(fields[3], "deleted")
        self.assertEqual(fields[4], "My Record")

    def test_creating_a_record_announces_only_the_creation(self):
        # a new record is already in the EDIT state when it is constructed, so saving it
        # is not a transition and must not add a second message beside proj-create
        rec = self.cli.create_record("My Record")

        self.assertEqual(self.notifier.messages, ["proj-create,dap,My Record"])
        self.assertEqual(rec.status.state, mstatus.EDIT)

    def test_a_state_change_is_announced_once(self):
        rec = self.cli.create_record("My Record")
        self.notifier.messages = []

        rec.status.set_state(mstatus.SUBMITTED)
        rec.save()

        self.assertEqual(len(self.notifier.messages), 1)
        fields = self.notifier.messages[0].split(",")
        self.assertEqual(fields[0], "proj-status")
        self.assertEqual(fields[1], "dap")
        self.assertEqual(fields[2], rec.id)
        self.assertEqual(fields[3], mstatus.SUBMITTED)
        self.assertEqual(fields[4], "My Record")

    def test_saving_without_a_state_change_announces_nothing(self):
        rec = self.cli.create_record("My Record")
        self.notifier.messages = []

        rec.save()
        rec.save()

        self.assertEqual(self.notifier.messages, [])

    def test_the_same_state_is_announced_only_once(self):
        rec = self.cli.create_record("My Record")
        self.notifier.messages = []

        rec.status.set_state(mstatus.SUBMITTED)
        rec.save()
        rec.save()

        self.assertEqual(len(self.notifier.messages), 1)

    def test_each_further_transition_is_announced(self):
        rec = self.cli.create_record("My Record")
        self.notifier.messages = []

        for state in (mstatus.SUBMITTED, mstatus.ACCEPTED, mstatus.PUBLISHED):
            rec.status.set_state(state)
            rec.save()

        self.assertEqual([m.split(",")[3] for m in self.notifier.messages],
                         [mstatus.SUBMITTED, mstatus.ACCEPTED, mstatus.PUBLISHED])

    def test_a_record_reloaded_from_the_database_does_not_re_announce(self):
        rec = self.cli.create_record("My Record")
        rec.status.set_state(mstatus.SUBMITTED)
        rec.save()
        self.notifier.messages = []

        again = self.cli.get_record_for(rec.id)
        again.save()

        self.assertEqual(self.notifier.messages, [])

    def test_a_broken_notifier_does_not_break_the_save(self):
        rec = self.cli.create_record("My Record")
        self.cli.notifier = FailingNotifier()

        rec.status.set_state(mstatus.SUBMITTED)
        rec.save()                                   # must not raise

        again = self.cli.get_record_for(rec.id)
        self.assertEqual(again.status.state, mstatus.SUBMITTED)

    def test_no_notifier_configured_is_harmless(self):
        rec = self.cli.create_record("My Record")
        self.cli.notifier = None

        rec.status.set_state(mstatus.SUBMITTED)
        rec.save()

        again = self.cli.get_record_for(rec.id)
        self.assertEqual(again.status.state, mstatus.SUBMITTED)


if __name__ == '__main__':
    test.main()
