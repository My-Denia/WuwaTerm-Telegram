# Changelog

## 0.11.0

- Pin WuwaTerm Core `0.22.0` in `core-lock.json`, including the Linux
  `cp311-abi3` native text-kernel wheel from the same release.
- Install and verify the native kernel wheel alongside Core and Telegram in
  `install_verified.py`, the Docker image and CI, and assert that Core's
  native kernel loads in the image and CI environments.
