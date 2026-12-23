import types
import unittest
from unittest import mock

from plexapi.exceptions import Unauthorized
from plexapi.playlist import Playlist

from MediaPlayer import PlexPlayer


class ConnectTest(unittest.TestCase):
	def connect(self, prompted=(), **credentials):
		"""Signs in while plex.tv rejects everything. Returns the credentials that were tried."""
		tried = []

		def reject(username, password=None, token=None):
			tried.append(password or token)
			raise Unauthorized('(401) unauthorized')

		with mock.patch('MediaPlayer.MyPlexAccount', reject), \
				mock.patch('MediaPlayer.time.sleep'), \
				mock.patch('MediaPlayer.getpass.getpass', side_effect=list(prompted)), \
				self.assertRaises(SystemExit) as exit_:
			PlexPlayer().connect('server', 'user', **credentials)
		self.assertEqual(exit_.exception.code, 1)
		return tried

	def test_asks_again_after_a_wrong_password(self):
		self.assertEqual(self.connect(prompted=['a', 'b', 'c']), ['a', 'b', 'c'])

	def test_asks_after_a_wrong_password_option(self):
		self.assertEqual(self.connect(prompted=['b', 'c'], password='a'), ['a', 'b', 'c'])

	def test_does_not_retry_a_rejected_token(self):
		self.assertEqual(self.connect(token='t'), ['t'])


class UpdatePlaylistTest(unittest.TestCase):
	def test_removes_a_track(self):
		playlist = mock.create_autospec(Playlist, instance=True, title='List')
		track = types.SimpleNamespace(title='Song', grandparentTitle='Artist', parentTitle='Album')
		PlexPlayer().update_playlist(playlist, track, present=False)
		playlist.removeItems.assert_called_once_with(track)


class TrackFilesTest(unittest.TestCase):
	def test_lists_every_file_of_a_track(self):
		def media(*files):
			return types.SimpleNamespace(parts=[types.SimpleNamespace(file=file, size=size) for file, size in files])
		track = types.SimpleNamespace(media=[media(('/m/a.mp3', 1)), media(('/m/a.flac', 2))])
		self.assertEqual(PlexPlayer().track_files(track), [('/m/a.mp3', 1), ('/m/a.flac', 2)])

	def test_metadata_includes_the_file(self):
		part = types.SimpleNamespace(file='/m/a.mp3', size=7)
		track = types.SimpleNamespace(
			title='Song', grandparentTitle='Artist', parentTitle='Album', index=1, userRating=6.0, key='/library/1',
			locations=['/m/a.mp3'], media=[types.SimpleNamespace(parts=[part])])
		tag = PlexPlayer().read_track_metadata(track)
		self.assertEqual((tag.file_path, tag.file_size), ('/m/a.mp3', 7))

	def test_metadata_of_an_untagged_track_is_empty_text(self):
		track = types.SimpleNamespace(
			title=None, grandparentTitle=None, parentTitle=None, index=None, userRating=6.0, key='/library/1', locations=[None], media=[])
		tag = PlexPlayer().read_track_metadata(track)
		self.assertEqual(str(tag), ' -  - ')
		self.assertIsNone(tag.file_path)


if __name__ == '__main__':
	unittest.main()
