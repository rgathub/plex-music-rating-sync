import contextlib
import io
import os
import tempfile
import types
import unittest
from unittest import mock

from plexapi.exceptions import BadRequest

from default_ratings import DefaultRatings
from sync_items import AudioTag, Playlist
from sync_ratings import PlexSync, parse_args


class SyncTest(unittest.TestCase):
	def create(self, sync, reverse=False, include_unrated=None):
		options = types.SimpleNamespace(
			reverse=reverse, player='MediaMonkey', dry=False, sync=sync, log='critical',
			server='server', username='user', passwd=None, token='token', db_path=None, include_unrated=include_unrated)
		with mock.patch.object(PlexSync, 'setup_logging'):
			agent = PlexSync(options)
		folder = tempfile.TemporaryDirectory()
		self.addCleanup(folder.cleanup)
		agent.default_ratings.path = os.path.join(folder.name, 'default_ratings.json')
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


	def create_with_tracks(self, *ratings, **options):
		"""
		Both players have the files 0.mp3, 1.mp3, ... for each (MediaMonkey rating, Plex rating).
		self.edits lists the (track number, rating) written to Plex, in order.
		"""
		agent = self.create(['tracks'], **options)
		self.edits, sources, destinations = [], [], []
		for number, (source_rating, plex_rating) in enumerate(ratings):
			source = AudioTag(title='Song', file_path='C:\\m\\{}.mp3'.format(number))
			source.file_size, source.rating, source.track = 10, source_rating, 0
			sources.append(source)
			part = types.SimpleNamespace(file='/m/{}.mp3'.format(number), size=10)
			destinations.append(types.SimpleNamespace(
				title='Song', grandparentTitle='Artist', parentTitle='Album', userRating=plex_rating, key=str(number),
				media=[types.SimpleNamespace(parts=[part])],
				edit=lambda number=number, **values: self.edits.append((number, values['userRating.value']))))
		agent.source_player.search_tracks = lambda key, value: [s for s in sources if s.rating > 0] if key == 'rating' else []
		agent.source_player.read_unrated_tracks = lambda: [s for s in sources if s.rating <= 0]
		agent.destination_player.read_all_tracks = lambda: destinations
		self.sources, self.destinations = sources, destinations
		agent.destination_player.search_tracks = lambda key, value: []
		return agent

	def test_ignores_unrated_tracks_by_default(self):
		self.create_with_tracks((0, None), (0.6, None)).sync()
		self.assertEqual(self.edits, [(1, 6)])

	def test_rates_tracks_that_are_unrated_on_both_sides(self):
		self.create_with_tracks((0, None), (0, 0.0), include_unrated=0.5).sync()
		self.assertEqual(self.edits, [(0, 1), (1, 1)])

	def test_uses_the_chosen_rating_for_unrated_tracks(self):
		self.create_with_tracks((0, None), include_unrated=2.5).sync()
		self.assertEqual(self.edits, [(0, 5)])

	def test_keeps_a_plex_rating_when_the_local_track_is_unrated(self):
		self.create_with_tracks((0, 8.0), include_unrated=0.5).sync()
		self.assertEqual(self.edits, [])

	def test_writes_real_ratings_last(self):
		# Plex shares one rating between copies of a recording, so the last one written counts
		self.create_with_tracks((0.6, None), (0, None), include_unrated=0.5).sync()
		self.assertEqual(self.edits, [(1, 1), (0, 6)])

	def test_rates_a_track_once_if_several_unrated_copies_match_it(self):
		agent = self.create_with_tracks((0, None), (0, None), include_unrated=0.5)
		self.sources[1].file_path = self.sources[0].file_path
		agent.sync()
		self.assertEqual(self.edits, [(0, 1)])

	def sync_with_failure(self, error):
		"""The first unrated track can not be written"""
		agent = self.create_with_tracks((0, None), (0, None), (0.6, None), include_unrated=0.5)
		self.destinations[0].edit = mock.Mock(side_effect=error)
		with self.assertLogs('PlexSync', 'ERROR') as logs, self.assertRaises(SystemExit) as exit_:
			agent.sync()
		self.assertEqual(exit_.exception.code, 1)
		return logs.output[-1]

	def test_continues_when_an_unrated_track_is_refused(self):
		self.assertIn('1 ratings', self.sync_with_failure(BadRequest('refused')))
		self.assertEqual(self.edits, [(1, 1), (2, 6)])

	def test_skips_unrated_tracks_but_not_real_ratings_when_the_connection_fails(self):
		self.assertIn('2 ratings', self.sync_with_failure(ConnectionError('timeout')))
		self.assertEqual(self.edits, [(2, 6)])

	def test_dry_run_does_not_rate_unrated_tracks(self):
		agent = self.create_with_tracks((0, None), include_unrated=0.5)
		agent.options.dry = agent.destination_player.dry_run = True
		agent.sync()
		self.assertEqual(self.edits, [])
		self.assertFalse(agent.default_ratings.includes('0', 0.1))

	def sync_ratings_with_failure(self, error, *ratings, answers=()):
		"""The first track can not be written"""
		agent = self.create_with_tracks(*ratings)
		self.destinations[0].edit = mock.Mock(side_effect=error)
		with self.assertLogs('PlexSync', 'ERROR') as logs, self.assertRaises(SystemExit) as exit_, \
				mock.patch('builtins.input', side_effect=list(answers)), contextlib.redirect_stdout(io.StringIO()):
			agent.sync()
		self.assertEqual(exit_.exception.code, 1)
		return logs.output[-1]

	def test_continues_when_a_rating_is_refused(self):
		self.assertIn('1 ratings', self.sync_ratings_with_failure(BadRequest('refused'), (0.4, None), (0.6, None)))
		self.assertEqual(self.edits, [(1, 6)])

	def test_skips_the_remaining_ratings_when_the_connection_fails(self):
		self.assertIn('2 ratings', self.sync_ratings_with_failure(ConnectionError('timeout'), (0.4, None), (0.6, None)))
		self.assertEqual(self.edits, [])

	def test_continues_when_the_rating_of_a_conflict_is_refused(self):
		self.assertIn('1 ratings', self.sync_ratings_with_failure(BadRequest('refused'), (0.4, 2.0), (0.6, 2.0), answers=['1']))
		self.assertEqual(self.edits, [(1, 6)])

	def test_continues_when_the_rating_of_a_single_conflict_is_refused(self):
		self.assertIn('1 ratings', self.sync_ratings_with_failure(BadRequest('refused'), (0.4, 2.0), (0.6, 2.0), answers=['3', '1', '1']))
		self.assertEqual(self.edits, [(1, 6)])

	def reverse_sync(self, defaults, *ratings):
		"""Syncs tracks with the Plex keys 0, 1, ... and these ratings. Returns the titles of the tracks it tried to match."""
		agent = self.create(['tracks'], reverse=True)
		agent.default_ratings.add(defaults)
		tracks = []
		for number, rating in enumerate(ratings):
			track = AudioTag(title='Song {}'.format(number))
			track.ID, track.rating = str(number), rating
			tracks.append(track)
		agent.source_player.search_tracks = lambda key, value: tracks
		agent.destination_player.read_all_tracks = lambda: []
		searched = []
		agent.destination_player.search_tracks = lambda key, value: searched.append(value) or []
		with self.assertLogs('PlexSync', 'INFO') as logs:
			agent.sync()
		self.logs = logs.output
		return searched

	def test_reverse_skips_ratings_that_were_only_defaults(self):
		self.assertEqual(self.reverse_sync({'0': 0.1}, 0.1, 0.1), ['Song 1'])
		self.assertTrue(any('Skipping 1 ' in line for line in self.logs))

	def test_reverse_copies_a_default_that_was_changed_in_plex(self):
		self.assertEqual(self.reverse_sync({'0': 0.1}, 0.8), ['Song 0'])

	def test_remembers_default_ratings_but_not_real_or_failed_ones(self):
		agent = self.create_with_tracks((0, None), (0, None), (0.1, None), include_unrated=0.5)
		self.destinations[0].edit = mock.Mock(side_effect=BadRequest('refused'))
		with self.assertLogs('PlexSync', 'ERROR'), self.assertRaises(SystemExit):
			agent.sync()
		saved = DefaultRatings(agent.default_ratings.path, 'server')
		self.assertEqual([saved.includes(key, 0.1) for key in '012'], [False, True, False])

	def test_default_ratings_belong_to_one_server(self):
		agent = self.create(['tracks'])
		agent.default_ratings.add({'0': 0.1})
		other = DefaultRatings(agent.default_ratings.path, 'other')
		self.assertFalse(other.includes('0', 0.1))
		other.add({'1': 0.1})
		self.assertTrue(DefaultRatings(agent.default_ratings.path, 'server').includes('0', 0.1))

	def test_warns_that_unrated_tracks_are_ignored_in_reverse(self):
		agent = self.create(['tracks'], reverse=True, include_unrated=0.5)
		agent.source_player.search_tracks = lambda key, value: []
		agent.destination_player.read_all_tracks = lambda: []
		with self.assertLogs('PlexSync', 'WARNING') as logs:
			agent.sync()
		self.assertIn('unrated', logs.output[0])


class ParseArgsTest(unittest.TestCase):
	def parse(self, *arguments, config=''):
		"""Parses in an empty folder, so that the config.ini of the user is not read"""
		previous = os.getcwd()
		with tempfile.TemporaryDirectory() as folder:
			os.chdir(folder)
			try:
				with open('config.ini', 'w') as file:
					file.write(config)
				with mock.patch('sys.argv', ['sync_ratings.py', '--server', 's', '--username', 'u', *arguments]):
					return parse_args()
			finally:
				os.chdir(previous)

	def test_unrated_tracks_are_not_included_by_default(self):
		self.assertIsNone(self.parse().include_unrated)

	def test_unrated_tracks_get_half_a_star_unless_specified(self):
		self.assertEqual(self.parse('--include-unrated').include_unrated, 0.5)
		self.assertEqual(self.parse('--include-unrated', '2').include_unrated, 2)

	def test_reads_the_rating_for_unrated_tracks_from_the_config_file(self):
		self.assertEqual(self.parse(config='include_unrated = 1.5').include_unrated, 1.5)

	def test_template_line_works_when_uncommented(self):
		template = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'config.ini.template')
		with open(template) as file:
			line = next(line for line in file if line.startswith('#include_unrated'))
		self.assertEqual(self.parse(config=line[1:]).include_unrated, 0.5)

	def test_command_line_overrides_the_config_file(self):
		self.assertEqual(self.parse('--include-unrated', '2', config='include_unrated = 1.5').include_unrated, 2)

	def test_rejects_ratings_that_are_not_half_stars_up_to_5(self):
		for value in ('0', '-1', '0.3', '5.5', 'nan', 'many'):
			with self.subTest(value=value), contextlib.redirect_stderr(io.StringIO()) as errors:
				with self.assertRaises(SystemExit):
					self.parse('--include-unrated=' + value)
				self.assertIn('0.5 to 5', errors.getvalue())


if __name__ == '__main__':
	unittest.main()
