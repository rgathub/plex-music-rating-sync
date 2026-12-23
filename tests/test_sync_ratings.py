import types
import unittest
from unittest import mock

from sync_items import AudioTag, Playlist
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

	def create_with_one_track(self, sync):
		"""Both players know the same file, but only the file identifies the track"""
		agent = self.create(sync)
		source = AudioTag(title='Song', file_path='C:\\m\\a.mp3')
		source.file_size, source.rating, source.track = 10, 0.6, 0
		part = types.SimpleNamespace(file='/m/a.mp3', size=10)
		self.plex_track = types.SimpleNamespace(
			title='Song', grandparentTitle='Artist', parentTitle='Album', userRating=None,
			media=[types.SimpleNamespace(parts=[part])], edit=mock.Mock())
		playlist = Playlist('List')
		playlist.tracks.append(source)
		agent.source_player.search_tracks = lambda key, value: [source]
		agent.source_player.read_playlists = lambda: [playlist]
		agent.destination_player.read_all_tracks = mock.Mock(return_value=[self.plex_track])
		agent.destination_player.find_playlist = lambda title: None
		agent.destination_player.create_playlist = mock.Mock()
		return agent

	def test_rates_the_track_with_the_same_file(self):
		self.create_with_one_track(['tracks']).sync()
		self.plex_track.edit.assert_called_once_with(**{'userRating.value': 6})

	def test_playlists_use_files_and_the_library_is_read_once(self):
		agent = self.create_with_one_track(['tracks', 'playlists'])
		agent.sync()
		agent.destination_player.create_playlist.assert_called_once_with('List', [self.plex_track])
		agent.destination_player.read_all_tracks.assert_called_once_with()


if __name__ == '__main__':
	unittest.main()
