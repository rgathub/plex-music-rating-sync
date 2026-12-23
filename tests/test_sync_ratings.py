import types
import unittest
from unittest import mock

from sync_ratings import PlexSync


class SyncTest(unittest.TestCase):
	def create(self, sync, reverse=False):
		options = types.SimpleNamespace(
			reverse=reverse, player='MediaMonkey', dry=False, sync=sync, log='critical',
			server='server', username='user', passwd=None, token='token', db_path=None)
		with mock.patch.object(PlexSync, 'setup_logging'):
			agent = PlexSync(options)
		agent.source_player.connect = agent.destination_player.connect = mock.Mock()
		return agent

	def test_warns_that_reverse_playlist_sync_is_not_supported(self):
		with self.assertLogs('PlexSync', 'WARNING') as logs:
			self.create(['playlists'], reverse=True).sync()
		self.assertIn('playlists', logs.output[0])

	def test_exits_with_an_error_when_ratings_could_not_be_written(self):
		agent = self.create(['tracks'], reverse=True)

		def fail():
			agent.destination_player.failed_updates = 2
		agent.sync_tracks = fail
		with self.assertLogs('PlexSync', 'ERROR') as logs, self.assertRaises(SystemExit) as exit_:
			agent.sync()
		self.assertEqual(exit_.exception.code, 1)
		self.assertIn('2 ratings', logs.output[-1])

	def test_ends_normally_when_everything_was_written(self):
		agent = self.create(['tracks'])
		agent.sync_tracks = mock.Mock()
		agent.sync()
		agent.sync_tracks.assert_called_once_with()


if __name__ == '__main__':
	unittest.main()
