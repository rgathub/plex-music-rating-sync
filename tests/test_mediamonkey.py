import os
import sqlite3
import tempfile
import unittest
from unittest import mock

from MediaPlayer import MediaMonkey

# Column types, collation and the ParentPlaylist check are copied from real MM4/MM5 databases.
SCHEMA = """
CREATE TABLE Songs (ID INTEGER PRIMARY KEY AUTOINCREMENT, Artist TEXT COLLATE IUNICODE, Album TEXT COLLATE IUNICODE,
	TrackNumber TEXT COLLATE IUNICODE, SongTitle TEXT COLLATE IUNICODE, SongPath TEXT COLLATE IUNICODE, FileLength INTEGER, Rating INTEGER);
CREATE TABLE Playlists (IDPlaylist INTEGER PRIMARY KEY AUTOINCREMENT, PlaylistName TEXT COLLATE IUNICODE,
	ParentPlaylist INTEGER CHECK(ParentPlaylist>=0 AND ParentPlaylist<>IDPlaylist), IsAutoPlaylist INTEGER);
CREATE TABLE PlaylistSongs (IDPlaylistSong INTEGER PRIMARY KEY AUTOINCREMENT, IDPlaylist INTEGER, IDSong INTEGER, SongOrder INTEGER);
"""

REAL_CONNECT = sqlite3.connect


def create_database(path, track_numbers=('1',)):
	os.makedirs(os.path.dirname(path), exist_ok=True)
	conn = sqlite3.connect(path)
	# MediaMonkey registers this collation itself; the code under test has to cope without it
	conn.create_collation('IUNICODE', lambda a, b: (a.lower() > b.lower()) - (a.lower() < b.lower()))
	conn.executescript(SCHEMA)
	for number in track_numbers:
		conn.execute(
			"INSERT INTO Songs (Artist, Album, TrackNumber, SongTitle, SongPath, FileLength, Rating) VALUES ('A', 'B', ?, 'Song', ':\\a.mp3', 1234, 60)",
			(number,))
	conn.executemany("INSERT INTO Playlists VALUES (?, ?, ?, ?)", [(1, 'rock', 0, 0), (2, 'Jazz', 0, 0), (3, 'Live', 1, 0)])
	conn.execute("INSERT INTO PlaylistSongs (IDPlaylist, IDSong, SongOrder) VALUES (3, 1, 0)")
	conn.commit()
	conn.close()


class MediaMonkeyTest(unittest.TestCase):
	def setUp(self):
		directory = tempfile.TemporaryDirectory()
		self.addCleanup(directory.cleanup)
		self.appdata = directory.name
		self.mm4 = os.path.join(self.appdata, 'MediaMonkey', 'MM.DB')
		self.mm5 = os.path.join(self.appdata, 'MediaMonkey5', 'MM5.DB')

	def connect(self, db_path=None):
		player = MediaMonkey()
		with mock.patch.dict(os.environ, {'APPDATA': self.appdata}):
			player.connect(db_path)
		self.addCleanup(lambda: player.conn.close())  # writing replaces the connection
		return player


class DetectDatabaseTest(MediaMonkeyTest):
	def create_both(self, mm4_time, mm5_time):
		for path, modified in ((self.mm4, mm4_time), (self.mm5, mm5_time)):
			create_database(path)
			os.utime(path, (modified, modified))

	def test_uses_mm5_when_it_was_modified_last(self):
		self.create_both(mm4_time=1000, mm5_time=2000)
		self.assertEqual(self.connect().db_path, self.mm5)

	def test_uses_mm4_when_it_was_modified_last(self):
		self.create_both(mm4_time=2000, mm5_time=1000)
		self.assertEqual(self.connect().db_path, self.mm4)

	def test_warns_about_the_database_it_did_not_choose(self):
		self.create_both(mm4_time=1000, mm5_time=2000)
		with self.assertLogs('PlexSync.MediaMonkey', 'WARNING') as logs:
			self.connect()
		self.assertIn(self.mm4, '\n'.join(logs.output))

	def test_explicit_path_wins(self):
		self.create_both(mm4_time=1000, mm5_time=2000)
		self.assertEqual(self.connect(self.mm4).db_path, self.mm4)


class ReadDatabaseTest(MediaMonkeyTest):
	def test_reads_root_and_nested_playlists(self):
		create_database(self.mm4)
		playlists = self.connect(self.mm4).read_playlists()
		self.assertEqual([p.name for p in playlists], ['Jazz', 'rock', 'rock.Live'])
		self.assertEqual([t.title for t in playlists[2].tracks], ['Song'])

	def test_track_numbers_are_integers(self):
		create_database(self.mm4, track_numbers=['1', '07', '3/12', '', None, '?', '(Site.Com)'])
		tracks = self.connect(self.mm4).search_tracks('rating', True)
		self.assertEqual([t.track for t in tracks], [1, 7, 3, 0, 0, 0, 0])

	def test_reads_all_tracks_with_their_files(self):
		create_database(self.mm4, track_numbers=['1', '2'])
		connection = REAL_CONNECT(self.mm4)
		connection.execute('UPDATE Songs SET Rating = -1 WHERE ID = 2')
		connection.commit()
		connection.close()
		player = self.connect(self.mm4)
		tracks = player.read_all_tracks()
		self.assertEqual([t.ID for t in tracks], [1, 2])
		self.assertEqual(player.track_files(tracks[1]), [(':\\a.mp3', 1234)])

	def test_only_tracks_without_a_rating_are_unrated(self):
		create_database(self.mm4, track_numbers=['1', '2', '3', '4'])
		connection = REAL_CONNECT(self.mm4)
		connection.executemany('UPDATE Songs SET Rating = ? WHERE ID = ?', [(-1, 1), (0, 2), (None, 3)])  # 0 is a rating of zero stars
		connection.commit()
		connection.close()
		self.assertEqual([t.ID for t in self.connect(self.mm4).read_unrated_tracks()], [1, 3])


class UpdateRatingTest(MediaMonkeyTest):
	def setUp(self):
		super().setUp()
		create_database(self.mm4)
		self.player = self.connect(self.mm4)
		self.track = self.player.search_tracks('rating', True)[0]

	def test_writes_the_rating(self):
		self.player.update_rating(self.track, 0.8)
		self.assertEqual(self.player.read_track_metadata(self.track).rating, 0.8)
		self.assertEqual(self.player.failed_updates, 0)
		self.assertEqual(self.track.rating, 0.8)

	def test_counts_a_failed_write(self):
		other = sqlite3.connect(self.mm4)
		self.addCleanup(other.close)
		other.execute('BEGIN EXCLUSIVE')
		with mock.patch('MediaPlayer.sqlite3.connect', lambda path: REAL_CONNECT(path, timeout=0)):
			self.player.update_rating(self.track, 0.8)
		self.assertEqual(self.player.failed_updates, 1)

	def test_counts_a_track_that_no_longer_exists(self):
		self.track.ID = 999
		self.player.update_rating(self.track, 0.8)
		self.assertEqual(self.player.failed_updates, 1)


if __name__ == '__main__':
	unittest.main()
