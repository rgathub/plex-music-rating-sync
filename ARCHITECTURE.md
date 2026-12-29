# Architecture Summary - Plex Music Rating Sync

## Project Overview

**Plex Music Rating Sync** is a Python-based synchronization tool that bridges the gap between local media players (specifically MediaMonkey) and Plex Media Server. Since Plex doesn't import music ratings from ID3 tags (by design, to maintain per-user preferences), this tool enables users to synchronize their personal music ratings and playlists between their local library and their Plex account.

### Purpose
- Synchronize track ratings between MediaMonkey and Plex
- Make playlists in Plex identical to those in MediaMonkey, including automatic ones
- Support bidirectional sync (local ↔ Plex)
- Provide conflict resolution for rating discrepancies
- Offer dry-run mode for safe testing

---

## High-Level Architecture

```
┌─────────────────┐           ┌──────────────────┐
│   MediaMonkey   │           │   Plex Server    │
│  (Local Player) │           │  (Remote Player) │
└────────┬────────┘           └────────┬─────────┘
         │                             │
         │ SQLite (MM.DB)              │ PlexAPI
         │                             │
    ┌────▼─────────────────────────────▼────┐
    │         MediaPlayer (Abstract)        │
    │  - connect()                          │
    │  - search_tracks()                    │
    │  - read_playlists()                   │
    │  - update_track_rating()              │
    │  - create_playlist()                  │
    └───────────────┬───────────────────────┘
                    │
         ┌──────────┴──────────┐
         │                     │
    ┌────▼────────┐    ┌───────▼──────┐
    │ MediaMonkey │    │  PlexPlayer  │
    │  (Concrete) │    │  (Concrete)  │
    └─────────────┘    └──────────────┘
                    │
         ┌──────────┴──────────┐
         │                     │
    ┌────▼───────┐    ┌────────▼────────┐
    │ TrackPair  │    │  PlaylistPair   │
    │ (SyncPair) │    │   (SyncPair)    │
    └────────────┘    └─────────────────┘
                    │
              ┌─────▼──────┐
              │  PlexSync  │
              │   (Main)   │
              └────────────┘
```

---

## Core Components

`sync_ratings.py` in the main folder is the only file to run. The modules it uses are in the `src` package:

| Module | Purpose |
|---|---|
| `MediaPlayer.py` | Access to MediaMonkey and Plex |
| `media_server.py` | Reads automatic playlists from MediaMonkey's media server |
| `sync_pair.py` | Matches and synchronizes tracks and playlists |
| `file_index.py` | Finds tracks by their file |
| `sync_items.py` | Track and playlist data |
| `default_ratings.py` | Remembers ratings written by `--include-unrated` |

### 1. **Entry Point: `sync_ratings.py`**
- Main executable script that orchestrates the entire synchronization process
- Parses command-line arguments and configuration files
- Instantiates `PlexSync` class to manage the sync operation
- Supports configuration via:
  - Command-line arguments
  - `config.ini` file
  - Interactive prompts (for password)

**Key Responsibilities:**
- CLI argument parsing (ConfigArgParse)
- Logging setup (file + console)
- Execution flow control

---

### 2. **Sync Orchestrator: `PlexSync` class**
Located in [sync_ratings.py](sync_ratings.py)

**Responsibilities:**
- Manages the overall synchronization workflow
- Determines sync direction (local → Plex or Plex → local)
- Handles track rating synchronization
- Handles playlist synchronization
- Manages conflict resolution
- Coordinates source and destination players

**Key Methods:**
- `sync()` - Main synchronization orchestrator
- `sync_tracks()` - Synchronizes track ratings
- `sync_playlists()` - Synchronizes playlists
- `setup_logging()` - Configures multi-handler logging system

---

### 3. **Player Abstraction: `src/MediaPlayer.py`**
Defines the abstract interface and concrete implementations for media players.

#### **Abstract Base Class: `MediaPlayer`**
Provides a unified interface for all media players with:
- Connection management
- Track search capabilities
- Metadata reading/writing
- Playlist operations
- Rating normalization (converts between different rating scales)

#### **Concrete Implementations:**

##### **`MediaMonkey` Class**
- Reads MediaMonkey's SQLite database (`MM.DB`) directly with Python's built-in `sqlite3`
- Auto-detects the database under `%APPDATA%` (v4.x: `MediaMonkey\MM.DB`; v5.x, experimental: `MediaMonkey5\MM5.DB`; the most recently modified one if both exist), or takes `--db-path`
- Opens the database read-only, and reopens it with write access on the first rating update
- Supports:
  - Reading/writing track ratings
  - Reading playlists. The database only has the rules of automatic playlists, so `load_auto_playlists()` asks the media server of the running MediaMonkey for their tracks
  - Searching the music library via SQL queries
  - Handling track metadata
- Not supported yet: creating or updating playlists in MediaMonkey (`create_playlist`, `update_playlist` raise `NotImplementedError`)

##### **`PlexPlayer` Class**
- Interfaces with Plex Media Server using PlexAPI library
- Connects via MyPlexAccount authentication
- Supports:
  - Track search by artist/title
  - Rating updates (normalized to 0-10 scale)
  - Playlist management
  - Music library section access

**Rating Normalization:**
- MediaMonkey: 0-100 scale
- Plex: 0-10 scale
- Internal: 0-1 normalized scale for consistency

---

### 4. **Synchronization Logic: `src/sync_pair.py`**

#### **`SyncPair` (Abstract Base Class)**
Defines the contract for pairing and synchronizing items between source and destination.

#### **`SyncState` Enum**
Represents the synchronization status:
- `UNKNOWN` - Initial state
- `UP_TO_DATE` - No sync needed
- `NEEDS_UPDATE` - One-way update required
- `CONFLICTING` - Both sides have different ratings
- `ERROR` - Sync failed

#### **`TrackPair` Class**
Manages synchronization of individual tracks:

**Matching by file (`src/file_index.py`):**
The destination library is read once, and a track is matched to the one stored in the same file:
1. The file name and size are the same
2. The folder decides between several such files. If size and folder point to different files, tags are used instead
3. If no file has the same size, the file name and its folder have to be the same, and the title and artist or album have to agree
4. The titles always have to agree, unless one is missing and the size is the same

Only the end of the path is compared, so the players may see the files under different roots, like `D:\Music` and `/data/Music`. If no single track is found, tags are used.

**Matching by tags:**
1. Searches destination for tracks matching artist and title
2. Uses fuzzy string matching (`difflib`) to handle minor differences
3. Calculates similarity scores based on:
   - Artist name similarity
   - Album name similarity (with special handling for empty albums)
   - Title similarity
   - Weighted combination score
4. Only considers candidates with the same title, apart from credits such as `(From "Film")` or `(feat. Artist)`; remixes, live and other versions do not match the original
5. Of those, only considers candidates whose artist (including the track artist on compilations) or album agrees (if both artists are known but differ, the track number has to match as well, unless one name contains the other), or whose title is identical when neither side has an artist or album
6. Selects best match with a score of at least 50 out of 100

**Conflict Resolution:**
- Automatic mode: Uses newer rating (if timestamps available)
- Manual mode: Prompts user to choose
- Options: keep source, keep destination, average both

**Sync Process:**
1. Match source track with destination candidate
2. Compare ratings
3. Determine sync state
4. Apply updates if needed (unless dry-run)

#### **`PlaylistPair` Class**
Manages playlist synchronization:
- Matches playlists by name
- Makes tracks and their order identical to the source (only the tracks if the source is in random order)
- Leaves the destination unchanged if the source has no tracks
- Looks up each track only once, even if it is in several playlists
- Handles nested playlists (parent/child hierarchy)

---

### 5. **Data Models: `src/sync_items.py`**

#### **`AudioTag` Class**
Lightweight data structure representing track metadata:
- Artist name
- Album name
- Track title
- Rating (normalized)
- Genre
- File path

#### **`Playlist` Class**
Represents a playlist:
- Name (with parent hierarchy support)
- Track list
- Auto-playlist flag (tracks are read from MediaMonkey's media server instead of the database)

---

## Data Flow

### Track Rating Synchronization Flow

```
1. User Invokes sync_ratings.py
   ↓
2. PlexSync initialization
   - Parse configuration
   - Set up logging
   - Determine sync direction
   ↓
3. Connect to Players
   - Source player connects (MediaMonkey database or Plex API)
   - Destination player connects
   ↓
4. Search Source Tracks
   - Query all rated tracks from source
   ↓
5. Create TrackPairs
   - For each source track, create a TrackPair
   ↓
6. Matching Phase
   - TrackPair searches destination for matching candidates
   - Uses fuzzy matching algorithm
   - Selects best match above threshold
   ↓
7. Synchronization Decision
   - Compare ratings between source and destination
   - Determine SyncState:
     * UP_TO_DATE → Skip
     * NEEDS_UPDATE → Queue for sync
     * CONFLICTING → Queue for conflict resolution
   ↓
8. Apply Updates
   - For NEEDS_UPDATE tracks: Update destination rating
   - For CONFLICTING tracks: Resolve conflict (auto/manual)
   ↓
9. Logging & Reporting
   - Log all changes to sync_ratings.log
   - Display summary to user
```

### Playlist Synchronization Flow

```
1. Read Playlists from Source
   ↓
2. Leave out skipped playlists, and read the tracks of
   automatic ones from MediaMonkey's media server (src/media_server.py)
   ↓
3. For each playlist:
   - Match playlist by name on destination
   - Compare tracks and their order
   - Create playlist on destination if needed
   - Add missing tracks, remove others, move those out of place (unless dry-run)
   - Read the playlist again and report an error if it is not identical
   ↓
4. Report playlists that could not be synchronized completely
```

---

## Key Design Patterns

### 1. **Abstract Factory Pattern**
- `MediaPlayer` serves as abstract base
- Concrete implementations (`MediaMonkey`, `PlexPlayer`) provide platform-specific logic
- Allows easy addition of new media players (iTunes, etc.)

### 2. **Strategy Pattern**
- `SyncPair` abstracts synchronization strategy
- Different strategies for tracks (`TrackPair`) vs playlists (`PlaylistPair`)

### 3. **Template Method Pattern**
- `SyncPair` defines skeleton of sync algorithm
- Subclasses implement specific steps (matching, conflict resolution)

### 4. **State Pattern**
- `SyncState` enum tracks synchronization state
- Different behavior based on state

---

## Dependencies

### Core Libraries:
- **PlexAPI** (≥4.18.3) - Plex Media Server communication
- **ConfigArgParse** - Combined config file + CLI argument parsing

### Platform Requirements:
- **Windows OS** (MediaMonkey is a Windows application; auto-detection looks under `%APPDATA%`)
- **MediaMonkey v4.x or v5.x** (writing ratings to v5.x is untested: its database uses a custom `IUNICODE` collation that Python's `sqlite3` lacks)
- **Python 3.10+**

---

## Configuration System

### Multi-level Configuration:
1. **config.ini** - Default values
2. **Command-line arguments** - Override config file
3. **Interactive prompts** - For sensitive data (passwords)

### Key Configuration Options:
- `--server` - Plex server name
- `--username` - Plex username
- `--token` - Plex API authentication token
- `--player` - Local media player (default: MediaMonkey)
- `--reverse` - Sync direction (Plex → Local instead of Local → Plex)
- `--dry` - Dry-run mode (no changes applied)
- `--sync` - Items to sync: tracks, playlists, or both
- `--skip-playlists` - Names of playlists that are not synchronized
- `--log` - Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)

---

## Logging System

### Multi-handler Architecture:
1. **File Handler** (`sync_ratings.log`)
   - Level: DEBUG (all messages)
   - Format: Explicit (includes function names, line numbers)
   - Encoding: UTF-8

2. **Console Error Handler** (stderr)
   - Level: WARNING and above
   - Format: Explicit
   - Purpose: Alert user to issues

3. **Console Info Handler** (stdout)
   - Level: User-configurable (default INFO)
   - Format: Brief timestamp + message
   - Custom filter for INFO/DEBUG only

---

## Limitations & Known Issues

1. **PlexAPI Admin Requirement:** PlexAPI appears to only work for PMS administrators
2. **Bidirectional Sync:** Not fully implemented (Plex → Local playlists missing)
3. **MediaMonkey Version:** Reading ratings and playlists works with v4.x and v5.x; writing ratings to v5.x (`--reverse`) is untested. Automatic playlists were only tested with v5.x
4. **Windows Only:** MediaMonkey runs on Windows, and database auto-detection only checks `%APPDATA%`
5. **No MediaMonkey playlist writes:** Plex → MediaMonkey playlist sync is not implemented
6. **Single Player Support:** Currently only MediaMonkey (iTunes planned but not implemented)

---

## Extensibility Points

### Adding New Media Players:
1. Create new class inheriting from `MediaPlayer`
2. Implement abstract methods:
   - `connect()`
   - `search_tracks()`
   - `read_playlists()`
   - `update_track_rating()`
   - `create_playlist()`
   - `read_track_metadata()`
3. Register in `PlexSync.get_player()` factory method

### Adding New Sync Items:
1. Create new data model class (similar to `AudioTag`, `Playlist`)
2. Create new `SyncPair` subclass (similar to `TrackPair`)
3. Implement matching algorithm and sync logic
4. Add option to `--sync` argument parser

---

## Future Enhancement Ideas

- **Setup wizard** - Guided configuration
- **Full bidirectional sync** - Complete Plex → Local implementation
- **Parallelization** - Speed up large library syncing
- **Better UI** - Interactive dialogs instead of CLI
- **iTunes support** - Additional media player
- **Cross-platform** - Linux/macOS support (requires different player integrations)
- **Incremental sync** - Only sync changed items since last run
- **Backup/restore** - Snapshot ratings before sync

---

## Security Considerations

1. **Password Handling:** 
   - Tool recommends using `--token` instead of `--passwd`
   - Passwords not stored in config file
   - Interactive prompt preferred

2. **Token Storage:**
   - Can be stored in config.ini
   - User responsible for securing config file

3. **Database Access:**
   - The MediaMonkey database is opened with the user's own file permissions; no elevation required
   - Read-only by default; writes only happen for rating updates outside `--dry` runs

---

## Performance Characteristics

### Bottlenecks:
1. **Fuzzy Matching:** Computationally expensive for large libraries
   - Mitigated by matching by file first
2. **Network Latency:** Plex API calls over network
3. **Database Locking:** Rating updates can fail with "database is locked" while MediaMonkey is running

### Scalability:
- Designed for personal music libraries (thousands of tracks)
- Not optimized for massive commercial-scale libraries
- Sequential processing (no parallelization yet)

---

## Testing Strategy

**Current State:** Unit tests cover database access, the media server, track matching, and rating and playlist synchronization. Run them with `python -m unittest discover -t . -s tests`.

**Recommended Testing:**
1. **Dry-run mode:** Primary safety mechanism
2. **Logging:** Verbose DEBUG mode for validation
3. **Manual verification:** Users verify changes in each system

**Testing Workflow:**
```bash
# Test with dry-run first
./sync_ratings.py --server MyServer --username user@email.com --dry --log DEBUG

# Review log file
cat sync_ratings.log

# Apply changes if satisfied
./sync_ratings.py --server MyServer --username user@email.com
```

---

## Summary

This is a well-structured, single-purpose utility that solves a specific problem: keeping music ratings synchronized between MediaMonkey and Plex. The architecture demonstrates good software engineering practices with:

- **Clean abstraction layers** (MediaPlayer interface)
- **Extensible design** (easy to add new players)
- **Robust error handling** (logging, dry-run mode)
- **Flexible configuration** (config file + CLI)
- **Intelligent matching** (fuzzy string matching for track identification)

The codebase is focused, maintainable, and well-suited for personal use, though there's room for enhancement in testing, bidirectional sync, and cross-platform support.
