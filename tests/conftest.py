"""Pytest fixtures and global patches for NKDash tests."""
import sys
from unittest.mock import MagicMock

# ── Patch services.cache (flask_caching) ───────────────────────────────
# Chart builders use @cache.memoize() which requires a Flask app context.
# Replace with a no-op mock so tests can run without Flask.
_mock_cache = MagicMock()
_mock_cache.memoize = lambda **kwargs: lambda f: f
sys.modules['services.cache'] = MagicMock()
sys.modules['services.cache'].cache = _mock_cache

# ── Patch dash.register_page prerequisites ───────────────────────────
# dash.register_page() validates that CONFIG['assets_folder'] is set.
# We set a dummy value so page modules can be imported in tests.
import dash._pages
dash._pages.CONFIG.update({
    'assets_folder': '/tmp',
    'name': 'test_app',
    'title': 'Test App',
    'description': '',
    'pages_folder': '/tmp/pages',
})

# Create a minimal Dash app so dash.get_app() works in pages/
import dash
app = dash.Dash(__name__, use_pages=False)
app.config.suppress_callback_exceptions = True
