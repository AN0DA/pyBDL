import os
from collections.abc import Callable
from pathlib import Path

from platformdirs import user_cache_dir as _user_cache_dir

user_cache_dir: Callable[[str, str], str] | None = _user_cache_dir


def _cache_directory(use_global_cache: bool) -> str:
    """Resolve the location without touching the cache directory."""
    if not use_global_cache:
        return str(Path.cwd() / ".cache" / "pybdl")
    if user_cache_dir is not None:
        return user_cache_dir("pybdl", "pybdl")
    return os.path.expanduser("~/.cache/pybdl")


def get_default_cache_path(use_global_cache: bool = False, custom_path: str | None = None) -> str:
    """
    Get the default cache directory path for pybdl.

    This function determines the appropriate cache directory based on user preference for global or project-local
    storage, and creates the directory if it does not exist.

    Args:
        use_global_cache: If True, use the global cache directory (e.g., ~/.cache/pybdl or system cache dir).
                          If False, use a project-scoped cache (./.cache/pybdl).
        custom_path: Custom cache directory path to use instead of defaults. If provided, this path is always used.

    Returns:
        str: Path to the cache directory (not a specific file).
    """
    cache_dir = custom_path or _cache_directory(use_global_cache)
    Path(cache_dir).mkdir(parents=True, exist_ok=True)
    return cache_dir


def get_cache_file_path(filename: str, use_global_cache: bool = False, custom_path: str | None = None) -> str:
    """
    Get the full path to a specific cache file in the appropriate cache directory.

    Args:
        filename: Name of the cache file (e.g., 'quota_cache.json').
        use_global_cache: If True, use the global cache directory.
        custom_path: Custom cache directory path to use instead of defaults.

    Returns:
        str: Full path to the cache file.
    """
    cache_dir = get_default_cache_path(use_global_cache, custom_path)
    return os.path.join(cache_dir, filename)


def resolve_cache_file_path(filename: str, use_global_cache: bool = False, custom_file: str | None = None) -> str:
    """
    Resolve a cache file path from either an explicit file or the default cache directory.

    Args:
        filename: Default file name when no explicit path is provided.
        use_global_cache: If True, use the global cache directory.
        custom_file: Explicit file path to use instead of the default cache directory.

    Returns:
        str: Full path to the cache file.
    """
    if custom_file:
        explicit_path = Path(custom_file)
        explicit_path.parent.mkdir(parents=True, exist_ok=True)
        return str(explicit_path)
    return get_cache_file_path(filename, use_global_cache=use_global_cache)
