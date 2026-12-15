# Task diagram

The GIF shows a single agent working on a repository. The PNG shows the
same route without animation. In a source checkout with Python 3 and Pillow,
regenerate both from the repository root.

```sh
python3 hack/render-task-flow.py
```

The [renderer](../../hack/render-task-flow.py) uses DejaVu Sans on Linux and
Arial on macOS and Windows. Use `--font` and `--bold-font` for other TrueType
files. It checks label widths before writing either image.
