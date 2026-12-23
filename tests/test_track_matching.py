import unittest

from MediaPlayer import MediaMonkey, PlexPlayer
from sync_items import AudioTag
from sync_pair import SyncState, TrackPair


class PlexTitle:
	def __init__(self, title):
		self.title = title


class PlexTrack:
	"""The parts of plexapi.audio.Track that matching reads"""

	def __init__(self, title, artist, album, index=1, original_title=None):
		self.title = title
		self.grandparentTitle = artist
		self.parentTitle = album
		self.originalTitle = original_title
		self.index = index
		self.userRating = None

	def artist(self):
		return PlexTitle(self.grandparentTitle)

	def album(self):
		return PlexTitle(self.parentTitle)


def tag(title, artist, album, track=1, track_artist=''):
	result = AudioTag(artist=artist, album=album, title=title)
	result.track = track
	result.track_artist = track_artist
	result.rating = 0.6
	return result


class TrackMatchingTest(unittest.TestCase):
	def match(self, source, *candidates):
		pair = TrackPair(MediaMonkey(), PlexPlayer(), source)
		self.score = pair.match(candidates=list(candidates))
		return pair

	def assertMatches(self, source, candidate):
		pair = self.match(source, candidate)
		self.assertIs(pair.destination, candidate)
		self.assertIs(pair.sync_state, SyncState.NEEDS_UPDATE)

	def assertRejected(self, source, candidate):
		pair = self.match(source, candidate)
		self.assertIsNone(pair.destination)
		self.assertIs(pair.sync_state, SyncState.ERROR)
		self.assertEqual(self.score, 0)

	def test_identical_track_scores_100(self):
		self.match(tag('Song', 'Artist', 'Album'), PlexTrack('Song', 'Artist', 'Album'))
		self.assertEqual(self.score, 100)

	def test_rejects_same_title_and_number_by_another_artist(self):
		self.assertRejected(tag('Intro', 'The xx', 'xx'), PlexTrack('Intro', 'Alt-J', 'An Awesome Wave'))

	def test_rejects_artists_who_only_share_a_surname(self):
		self.assertRejected(tag('Tum', 'Jagjit Singh', 'Marasim'), PlexTrack('Tum', 'Arijit Singh', 'Aashiqui'))

	def test_rejects_when_only_the_various_artists_placeholder_agrees(self):
		self.assertRejected(tag('Intro', 'Various Artists', 'Summer Hits'), PlexTrack('Intro', 'Various Artists', 'Piano Moods'))

	def test_rejects_when_only_missing_albums_agree(self):
		self.assertRejected(tag('Intro', 'The xx', ''), PlexTrack('Intro', 'Alt-J', '[Unknown Album]'))

	def test_accepts_track_artist_on_a_compilation(self):
		self.assertMatches(
			tag('Intro', 'The xx', 'xx', track=1),
			PlexTrack('Intro', 'Various Artists', 'Indie Mix', index=9, original_title='The xx'))

	def test_accepts_track_artist_of_a_plex_source(self):
		self.assertMatches(
			tag('Intro', 'Various Artists', 'Indie Mix', track=9, track_artist='The xx'),
			PlexTrack('Intro', 'The xx', 'xx', index=1))

	def test_accepts_one_of_several_artists(self):
		self.assertMatches(
			tag('Hum To Yun', 'Jagjit Singh; Chitra Singh', '', track=0),
			PlexTrack('Hum To Yun', 'Jagjit Singh', '5 CDs', index=4))

	def test_accepts_artist_in_different_case(self):
		self.assertMatches(
			tag('Breathless', 'SHANKAR MAHADEVAN', ''), PlexTrack('Breathless', 'Shankar Mahadevan', 'Gems', index=3))

	def test_accepts_agreeing_album_when_artist_is_missing(self):
		self.assertMatches(
			tag('Ez-Ez', '', 'Dhurandhar', track=2),
			PlexTrack('Ez-Ez', 'Various Artists', 'Dhurandhar (Original Motion Picture Soundtrack)', index=2))

	def test_accepts_identical_title_when_neither_side_has_artist_or_album(self):
		self.assertMatches(tag('Raag Todi (Trad.)', '', '', track=0), PlexTrack('Raag Todi (Trad.)', 'Various Artists', '', index=4))

	def test_rejects_different_title_when_neither_side_has_artist_or_album(self):
		self.assertRejected(tag('Raag Todi', '', '', track=4), PlexTrack('Raag Todi (Trad.)', 'Various Artists', '', index=4))

	def test_falls_back_to_the_candidate_that_agrees(self):
		# The wrong artist's track outscores the right one on track number and album spelling
		wrong = PlexTrack('Intro', 'The yy', 'Live at Rome', index=1)
		right = PlexTrack('Intro', 'Various Artists', 'Indie Mix', index=9, original_title='The xx')
		pair = self.match(tag('Intro', 'The xx', 'Live at Reading', track=1), wrong, right)
		self.assertIs(pair.destination, right)


if __name__ == '__main__':
	unittest.main()
