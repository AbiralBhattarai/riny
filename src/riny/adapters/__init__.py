"""Framework adapters. Importing riny never imports a framework.

The aiohttp and websockets modules do import theirs, so they are only loaded on first use.
"""
