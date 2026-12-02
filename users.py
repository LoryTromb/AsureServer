"""User accounts and their layer roles, stored in the Cosmos users container.

Create a user, or update an existing one (asks for the password):
    python users.py <username> <role> [<role> ...]

Example:
    python users.py alice gold_read silver_read
"""

import getpass
import hashlib
import hmac
import os
import re
import sys

from azure.cosmos.exceptions import CosmosResourceNotFoundError

from azure_clients import get_cosmos_container

ROLES = {"bronze_read", "silver_read", "gold_read"}
HASH_ITERATIONS = 600_000
USERNAME_PATTERN = re.compile(r"[A-Za-z0-9_.-]{1,64}")  # also a valid Cosmos id


def _users_container():
    return get_cosmos_container("COSMOS_USERS_CONTAINER", partition_key="/id")


def _hash_password(password, salt, iterations):
    return hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations).hex()


def save_user(username, password, roles):
    if not USERNAME_PATTERN.fullmatch(username):
        raise ValueError("Username may only use letters, digits, '_', '.' and '-'")

    unknown = set(roles) - ROLES
    if unknown:
        raise ValueError(f"Unknown roles {sorted(unknown)}. Valid roles: {sorted(ROLES)}")

    salt = os.urandom(16)
    _users_container().upsert_item({
        "id": username,
        "roles": sorted(set(roles)),
        "salt": salt.hex(),
        "iterations": HASH_ITERATIONS,
        "password_hash": _hash_password(password, salt, HASH_ITERATIONS),
    })


def authenticate(username, password):
    """Return the user's roles if the username and password match, otherwise None."""
    if not USERNAME_PATTERN.fullmatch(username):
        return None

    try:
        user = _users_container().read_item(item=username, partition_key=username)
    except CosmosResourceNotFoundError:
        return None

    attempt = _hash_password(password, bytes.fromhex(user["salt"]), user["iterations"])
    if not hmac.compare_digest(attempt, user["password_hash"]):
        return None

    return user["roles"]


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)

    username, roles = sys.argv[1], sys.argv[2:]
    password = getpass.getpass(f"Password for {username}: ")
    if not password:
        sys.exit("Password cannot be empty")

    try:
        save_user(username, password, roles)
    except ValueError as error:
        sys.exit(str(error))

    print(f"Saved user '{username}' with roles {sorted(set(roles))}")


if __name__ == "__main__":
    main()
