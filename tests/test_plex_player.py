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
		track = mock.Mock(title='Song')
		track.artist.return_value.title = 'Artist'
		track.album.return_value.title = 'Album'
		PlexPlayer().update_playlist(playlist, track, present=False)
		playlist.removeItems.assert_called_once_with(track)


if __name__ == '__main__':
	unittest.main()
