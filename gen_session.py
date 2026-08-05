"""
gen_session.py — Run this ONCE on your local machine to generate
the PYROGRAM_SESSION string. Copy the output into Railway env vars.

Usage:
    pip install pyrogram tgcrypto
    python gen_session.py

You will be prompted for your phone number + OTP code.
After that, a session string is printed — copy it to Railway.
"""

import asyncio
from pyrogram import Client


async def main():
    print("=" * 60)
    print("  ZY Bot — Pyrogram Session Generator")
    print("=" * 60)
    print()
    print("Get your API credentials from: https://my.telegram.org")
    print()

    api_id   = int(input("Enter your API ID: ").strip())
    api_hash = input("Enter your API Hash: ").strip()

    print()
    print("Connecting to Telegram...")
    print("You'll receive an OTP code via Telegram or SMS.")
    print()

    async with Client(
        name       = "session_gen",
        api_id     = api_id,
        api_hash   = api_hash,
        in_memory  = True,
    ) as app:
        session_string = await app.export_session_string()

    print()
    print("=" * 60)
    print("  SUCCESS — Your session string:")
    print("=" * 60)
    print()
    print(session_string)
    print()
    print("=" * 60)
    print("Copy the string above and set it as:")
    print("  Railway env var: PYROGRAM_SESSION")
    print()
    print("Also set these Railway env vars:")
    print(f"  TELEGRAM_API_ID   = {api_id}")
    print(f"  TELEGRAM_API_HASH = {api_hash}")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
