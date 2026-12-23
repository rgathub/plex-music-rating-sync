import abc
from enum import Enum, auto
from fuzzywuzzy import fuzz
import logging
import numpy as np

from MediaPlayer import MediaPlayer
from sync_items import Playlist, AudioTag


class SyncState(Enum):
	UNKNOWN = auto()
	UP_TO_DATE = auto()
	NEEDS_UPDATE = auto()
	CONFLICTING = auto()
	ERROR = auto()


class SyncPair(abc.ABC):
	source = None
	destination = None
	sync_state = SyncState.UNKNOWN

	def __init__(self, source_player, destination_player):
		# """
		# TODO: this is no longer true - not sure if it matters
		# :type local_player: MediaPlayer.MediaPlayer
		# :type remote_player: MediaPlayer.PlexPlayer
		# """
		self.source_player: MediaPlayer = source_player
		self.destination_player: MediaPlayer = destination_player

	@abc.abstractmethod
	def match(self):
		"""Tries to find a match on the destination player that matches the source replica as good as possible"""

	@abc.abstractmethod
	def resolve_conflict(self):
		"""Tries to resolve a conflict as good as possible and optionally prompts the user to resolve it manually"""

	@abc.abstractmethod
	def similarity(self, candidate):
		"""Determines the similarity of the source replica with the candidate replica"""

	@abc.abstractmethod
	def sync(self):
		"""
		Synchronizes the source and destination replicas
		:return flag indicating success
		:rtype: bool
		"""


class TrackPair(SyncPair):
	# Artist and album names at least this similar (0-100) count as the same.
	# Lower values accept artists who only share a surname.
	name_agreement_threshold = 90
	rating_source = 0.0
	rating_destination = 0.0

	def __init__(self, source_player, destination_player, source_track: AudioTag):
		# """
		# TODO: this is no longer true - not sure if it matters
		# :type local_player: MediaPlayer.MediaPlayer
		# :type remote_player: MediaPlayer.PlexPlayer
		# """
		super(TrackPair, self).__init__(source_player, destination_player)
		self.logger = logging.getLogger('PlexSync.TrackPair')
		self.source = source_track

	def albums_similarity(self, destination=None):
		"""
		Determines how similar two album names are. It takes into account different conventions for empty album names.
		:type destination: str
			optional album title to compare the album name of the source track with
		:returns a similarity rating [0, 100]
		:rtype: int
		"""
		if destination is None:
			destination = self.destination
		if self.both_albums_empty(destination=destination):
			return 100
		else:
			if self.destination_player.name() == "PlexPlayer":
				return fuzz.ratio(self.source.album, destination.parentTitle)
			else:
				return fuzz.ratio(self.source.album, destination.album)

	def both_albums_empty(self, destination=None):
		if destination is None:
			destination = self.destination
		if self.destination_player.name() == "PlexPlayer":
			return self.source_player.album_empty(self.source.album) and self.destination_player.album_empty(destination.parentTitle)
		else:
			return self.source_player.album_empty(self.source.album) and self.destination_player.album_empty(destination.album)

	def artists_similarity(self, candidate):
		"""
		Determines how similar the artists are, ignoring case, word order and additional artists.
		On compilations the album artist is only a placeholder, so the track artists are compared as well.
		:returns a similarity rating [0, 100]
		:rtype: int
		"""
		return max((
			fuzz.token_set_ratio(a, b)
			for a in self.known_artists(self.source.artist, self.source.track_artist)
			for b in self.candidate_artists(candidate)), default=0)

	@staticmethod
	def known_artists(*artists):
		return [artist for artist in artists if artist and artist.strip().lower() not in ('', 'various artists')]

	def candidate_artists(self, candidate):
		if self.destination_player.name() == "PlexPlayer":
			# Read via vars(), because plexapi reloads the track from the server when an attribute is None
			return self.known_artists(candidate.grandparentTitle, vars(candidate).get('originalTitle'))
		return self.known_artists(candidate.artist, candidate.track_artist)

	def is_same_recording(self, candidate):
		"""
		Many songs share a title, so the artist or the album has to agree as well. A missing name agrees with nothing.
		Only if neither side has any artist or album, an identical title is enough.
		:rtype: bool
		"""
		if self.artists_similarity(candidate) >= self.name_agreement_threshold:
			return True
		album = candidate.parentTitle if self.destination_player.name() == "PlexPlayer" else candidate.album
		has_source_album = bool(self.source.album) and not self.source_player.album_empty(self.source.album)
		has_candidate_album = bool(album) and not self.destination_player.album_empty(album)
		if not has_source_album and not has_candidate_album:
			artists = self.known_artists(self.source.artist, self.source.track_artist) + self.candidate_artists(candidate)
			return not artists and self.source.title.lower() == candidate.title.lower()
		if not has_source_album or not has_candidate_album:
			return False
		return fuzz.token_set_ratio(self.source.album, album) >= self.name_agreement_threshold

	def match(self, candidates=None, match_threshold=50):
		# TODO: threshold should be configurable
		if self.source is None:
			raise RuntimeError('Source track not set')

		if candidates is None:
			try:
				candidates = self.destination_player.search_tracks(key="title", value=self.source.title)
			except ValueError as e:
				self.logger.error(f"Failed to search tracks for track '{self.source}' stored at {self.source.file_path}.")
				raise e

		if len(candidates) == 0:
			self.sync_state = SyncState.ERROR
			self.logger.warning('No match found for {}'.format(self.source))
			return 0
		same_recordings = [candidate for candidate in candidates if self.is_same_recording(candidate)]
		if len(same_recordings) == 0:
			self.sync_state = SyncState.ERROR
			self.logger.warning('No match found for {}: neither artist nor album agree with any of the {} tracks with this title'.format(
				self.source, len(candidates)))
			return 0
		candidates = same_recordings
		scores = np.array([self.similarity(candidate) for candidate in candidates])
		ranks = scores.argsort()
		score = scores[ranks[-1]]
		if score < match_threshold:
			self.sync_state = SyncState.ERROR
			self.logger.debug('Score of best candidate {} is too low: {} < {}'.format(
				self.destination_player.format(candidates[ranks[-1]]), score, match_threshold
			))
			return 0

		self.destination = candidates[ranks[-1]]
		self.logger.debug('Found match with score {} for {}: {}'.format(
			score, self.source, self.destination_player.format(self.destination)
		))
		if score != 100:
			self.logger.info('Found match with score {} for {}: {}'.format(
				score, self.source, self.destination_player.format(self.destination)
			))

		self.rating_source = self.source.rating

		# TODO make this a class method so that all code to get rating is standard
		if self.destination_player.name() == "PlexPlayer":
			self.rating_destination = self.destination_player.get_normed_rating(self.destination.userRating)
		else:
			self.rating_destination = self.destination.rating

		if self.rating_source == self.rating_destination:
			self.sync_state = SyncState.UP_TO_DATE
		elif self.rating_source == 0.0 or self.rating_destination == 0.0:
			self.sync_state = SyncState.NEEDS_UPDATE
		elif self.rating_source != self.rating_destination:
			self.sync_state = SyncState.CONFLICTING
			self.logger.warning('Found match with conflicting ratings: {} (Source: {} | Destination: {})'.format(
				self.source, self.rating_source, self.rating_destination)
			)

		return score

	def resolve_conflict(self):
		prompt = {
			"1": "{}: ({}) - Rating: {}".format(self.source_player.name(), self.source, self.rating_source),
			"2": "{}: ({}) - Rating: {}".format(self.destination_player.name(), self.destination, self.rating_destination),
			"3": "New rating",
			"4": "Skip",
			"5": "Cancel resolving conflicts",
		}
		choose = True
		while choose:
			choose = False
			for key in prompt:
				print('\t[{}]: {}'.format(key, prompt[key]))

			choice = input('Select how to resolve conflicting rating: ')
			if choice == '1':
				# apply source rating to destination
				self.destination_player.update_rating(self.destination, self.rating_source)
				return True
			elif choice == '2':
				# apply destination rating to source
				self.source_player.update_rating(self.source, self.rating_destination)
				return True
			elif choice == '3':
				# apply new rating to source and destination
				new_rating = input('Please enter a rating between 0 and 10: ')
				try:
					new_rating = int(new_rating) / 10
					if new_rating < 0:
						raise Exception('Ratings below 0 not allowed')
					elif new_rating > 1:
						raise Exception('Ratings above 10 not allowed')
					self.destination_player.update_rating(self.destination, new_rating)
					self.source_player.update_rating(self.source, new_rating)
					return True
				except Exception as e:
					print('Error:', e)
					print('Rating {} is not a valid rating, please choose an integer between 0 and 10'.format(new_rating))
					choose = True
			elif choice == '4':
				return True
			elif choice == '5':
				return False
			else:
				print('{} is not a valid choice, please try again.'.format(choice))
				choose = True

		print('you chose {} which is {}'.format(choice, prompt[choice]))
		return NotImplemented

	def similarity(self, candidate):
		"""
		Determines the matching similarity of @candidate with the source query track
		:type candidate: Track
		:returns a similarity rating [0.0, 100.0]
		:rtype: float
		"""
		if self.destination_player.name() == "PlexPlayer":
			scores = np.array([
				fuzz.ratio(self.source.title, candidate.title),
				self.artists_similarity(candidate),
				100. if self.source.track == candidate.index else 0.,
				self.albums_similarity(destination=candidate)])
		else:
			scores = np.array([
				fuzz.ratio(self.source.title, candidate.title),
				self.artists_similarity(candidate),
				100. if self.source.track == candidate.track else 0.,
				self.albums_similarity(destination=candidate)])
		return np.average(scores)

	def sync(self, force=False):
		if self.rating_destination <= 0.0 or force:
			# Propagate the rating of the source track to the destination track
			self.destination_player.update_rating(self.destination, self.rating_source)
		else:
			return False
		return True


class PlaylistPair(SyncPair):
	# TODO: finish implementing playlist sync for MediaMonkey -> Plexfo
	destination = None

	def __init__(self, source_player, destination_player, local_playlist):
		"""
		:type source_player: MediaPlayer.MediaPlayer
		:type destination_player: MediaPlayer.PlexPlayer
		:type local_playlist: Playlist
		"""
		super(PlaylistPair, self).__init__(source_player, destination_player)
		self.logger = logging.getLogger('PlexSync.TrackPair')
		self.local = local_playlist

	def match(self):
		"""
		If the local playlist does not exist on the remote player, create it
		:return: None
		"""
		self.destination = self.destination_player.find_playlist(title=self.local.name)

	def resolve_conflict(self):
		raise NotImplementedError

	def similarity(self, candidate):
		raise NotImplementedError

	def sync(self):
		"""
		This sync routine is non-destructive and one-way. It will propagate local additions to the remote. Replicas
		existing only on the remote will not be removed or propagated to the local replica.
		:return: flag indicating success
		:rtype: bool
		"""
		self.logger.info('Synchronizing playlist {}'.format(self.local.name))
		track_pairs = [TrackPair(self.source_player, self.destination_player, track) for track in self.local.tracks]
		for pair in track_pairs:
			pair.match()

		if self.destination is None:  # create a new playlist with all tracks
			remote_tracks = [pair.destination for pair in track_pairs if pair.destination is not None]
			self.destination = self.destination_player.create_playlist(self.local.name, remote_tracks)
		else:  # playlist already exists, check which items need to be updated
			remote_tracks = self.destination.items()
			for pair in track_pairs:
				if pair.destination is not None and pair.destination not in remote_tracks:
					self.destination_player.update_playlist(self.destination, pair.destination, True)

		return True
