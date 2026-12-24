# Cinema Sync From Obsidian

The Cinema page reads `data/cinema.json`. Generate it from the Markdown notes in the Obsidian Cinema folder:

```bash
python3 scripts/sync_cinema.py
```

The default source is:

```text
/Users/andrea/Obsidian/Aristotle/personal/cinema
```

Use `--source` to sync another folder:

```bash
python3 scripts/sync_cinema.py --source "/absolute/path/to/cinema"
```

Each note contributes its frontmatter, summary blockquote, and `## Notes` section. Artwork, trailer IDs, release-year corrections, and accent colors live in `data/cinema-overrides.json`, keyed by the note filename.

The shelf shows small copies of the posters from `assets/images/cinema/thumbs`. The sync makes any that are missing, which needs Pillow (`pip install Pillow`); without it the page uses the full poster. If you replace a poster, delete its thumbnail and sync again.

After adding a new Cinema note:

1. Add its visual metadata to `data/cinema-overrides.json`.
2. Run `python3 scripts/sync_cinema.py`.
3. Preview `cinema.html`.
4. Commit the updated JSON and any new artwork.
