#!/usr/bin/env python3
"""Version utilities for Pipecat release automation.

This script provides utilities for version management, PyPI interaction,
and requirements file updates used by the smart auto-release workflow.
"""

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Optional, Tuple

import requests
from packaging import version


class VersionUtils:
    """Utilities for version management and PyPI interaction."""
    
    def __init__(self, package_name: str = "dv-pipecat-ai"):
        self.package_name = package_name
        self.repo_root = Path(__file__).parent.parent
        self.requirements_file = self.repo_root / "examples/ringg-chatbot/remote-requirements.txt"
    
    def get_pypi_latest_version(self) -> Optional[str]:
        """Get the latest version from PyPI, preferring dev versions."""
        try:
            response = requests.get(f"https://pypi.org/pypi/{self.package_name}/json", timeout=10)
            if response.status_code != 200:
                print(f"❌ Failed to fetch PyPI data: HTTP {response.status_code}")
                return None
            
            data = response.json()
            versions = list(data['releases'].keys())
            
            if not versions:
                print("❌ No versions found on PyPI")
                return None
            
            # Filter for dev versions and get the latest
            dev_versions = [v for v in versions if 'dev' in v]
            if dev_versions:
                # Sort by version number
                dev_versions.sort(key=version.parse, reverse=True)
                latest = dev_versions[0]
                print(f"📦 Latest PyPI dev version: {latest}")
                return latest
            else:
                # Fallback to all versions if no dev versions
                versions.sort(key=version.parse, reverse=True)
                latest = versions[0]
                print(f"📦 Latest PyPI version: {latest}")
                return latest
                
        except requests.RequestException as e:
            print(f"❌ Network error fetching PyPI data: {e}")
            return None
        except Exception as e:
            print(f"❌ Error parsing PyPI data: {e}")
            return None
    
    def get_requirements_version(self) -> Optional[str]:
        """Get the current version from remote-requirements.txt."""
        try:
            if not self.requirements_file.exists():
                print(f"❌ Requirements file not found: {self.requirements_file}")
                return None
            
            content = self.requirements_file.read_text()
            
            # Look for pattern like: dv-pipecat-ai[daily,cartesia,openai,silero,deepgram,azure,elevenlabs,google,groq,sentry,soundfile]==0.0.74.dev613
            pattern = rf"{re.escape(self.package_name)}\[.*?\]==([^\s\]]+)"
            match = re.search(pattern, content)
            
            if match:
                version_str = match.group(1)
                print(f"📝 Requirements file version: {version_str}")
                return version_str
            else:
                print(f"❌ Could not find {self.package_name} in requirements file")
                return None
                
        except Exception as e:
            print(f"❌ Error reading requirements file: {e}")
            return None
    
    def increment_version(self, current_version: str) -> str:
        """Increment a dev version number."""
        # Match pattern like 0.0.74.dev613
        match = re.match(r'(\d+)\.(\d+)\.(\d+)\.dev(\d+)', current_version)
        if match:
            major, minor, patch, dev = match.groups()
            new_dev = int(dev) + 1
            new_version = f"{major}.{minor}.{patch}.dev{new_dev}"
            print(f"📈 Incremented version: {current_version} → {new_version}")
            return new_version
        else:
            # Fallback for unexpected format
            print(f"⚠️  Unexpected version format: {current_version}, using fallback")
            return "0.0.1.dev1"
    
    def update_requirements_file(self, new_version: str) -> bool:
        """Update the requirements file with a new version."""
        try:
            if not self.requirements_file.exists():
                print(f"❌ Requirements file not found: {self.requirements_file}")
                return False
            
            content = self.requirements_file.read_text()
            
            # Pattern to match the full package specification
            pattern = rf"{re.escape(self.package_name)}\[.*?\]==([^\s\]]+)"
            replacement = rf"{self.package_name}[daily,cartesia,openai,silero,deepgram,azure,elevenlabs,google,groq,sentry,soundfile]=={new_version}"
            
            new_content = re.sub(pattern, replacement, content)
            
            if new_content == content:
                print(f"⚠️  No changes made to requirements file (pattern not found)")
                return False
            
            # Write back the updated content
            self.requirements_file.write_text(new_content)
            print(f"✅ Updated requirements file with version {new_version}")
            
            # Show the updated line
            for line_num, line in enumerate(new_content.splitlines(), 1):
                if self.package_name in line:
                    print(f"   Line {line_num}: {line}")
                    break
            
            return True
            
        except Exception as e:
            print(f"❌ Error updating requirements file: {e}")
            return False
    
    def check_version_consistency(self) -> Tuple[bool, str, Optional[str], Optional[str]]:
        """Check version consistency between PyPI and requirements file.
        
        Returns:
            (needs_release, reason, pypi_version, requirements_version)
        """
        pypi_version = self.get_pypi_latest_version()
        requirements_version = self.get_requirements_version()
        
        if pypi_version is None:
            return False, "Could not fetch PyPI version", None, requirements_version
        
        if requirements_version is None:
            return False, "Could not read requirements version", pypi_version, None
        
        if pypi_version == requirements_version:
            return True, "Versions match - auto-bump needed", pypi_version, requirements_version
        else:
            return False, "Developer already updated version", pypi_version, requirements_version
    
    def validate_version_format(self, version_str: str) -> bool:
        """Validate that a version string follows the expected format."""
        pattern = r'^\d+\.\d+\.\d+\.dev\d+$'
        is_valid = bool(re.match(pattern, version_str))
        
        if is_valid:
            print(f"✅ Version format valid: {version_str}")
        else:
            print(f"❌ Invalid version format: {version_str} (expected: X.Y.Z.devN)")
        
        return is_valid
    
    def get_version_info(self) -> dict:
        """Get comprehensive version information."""
        pypi_version = self.get_pypi_latest_version()
        requirements_version = self.get_requirements_version()
        needs_release, reason, _, _ = self.check_version_consistency()
        
        info = {
            "package_name": self.package_name,
            "pypi_version": pypi_version,
            "requirements_version": requirements_version,
            "needs_release": needs_release,
            "reason": reason,
            "requirements_file": str(self.requirements_file)
        }
        
        if needs_release and pypi_version:
            info["next_version"] = self.increment_version(pypi_version)
        
        return info


def main():
    """CLI interface for version utilities."""
    parser = argparse.ArgumentParser(description="Pipecat version management utilities")
    parser.add_argument("--package", default="dv-pipecat-ai", help="Package name")
    
    subparsers = parser.add_subparsers(dest="command", help="Available commands")
    
    # Check command
    subparsers.add_parser("check", help="Check version consistency")
    
    # Update command  
    update_parser = subparsers.add_parser("update", help="Update requirements file")
    update_parser.add_argument("version", help="New version to set")
    
    # Info command
    info_parser = subparsers.add_parser("info", help="Get version information")
    info_parser.add_argument("--json", action="store_true", help="Output as JSON")
    
    # Increment command
    increment_parser = subparsers.add_parser("increment", help="Increment current version")
    increment_parser.add_argument("--dry-run", action="store_true", help="Show what would be changed")
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        return 1
    
    utils = VersionUtils(args.package)
    
    if args.command == "check":
        needs_release, reason, pypi_version, req_version = utils.check_version_consistency()
        print(f"\n📊 Version Check Results:")
        print(f"   PyPI version: {pypi_version}")
        print(f"   Requirements version: {req_version}")
        print(f"   Needs release: {'✅ YES' if needs_release else '❌ NO'}")
        print(f"   Reason: {reason}")
        return 0 if needs_release else 1
    
    elif args.command == "update":
        if not utils.validate_version_format(args.version):
            return 1
        success = utils.update_requirements_file(args.version)
        return 0 if success else 1
    
    elif args.command == "info":
        info = utils.get_version_info()
        if args.json:
            print(json.dumps(info, indent=2))
        else:
            print(f"\n📋 Version Information:")
            for key, value in info.items():
                print(f"   {key}: {value}")
        return 0
    
    elif args.command == "increment":
        pypi_version = utils.get_pypi_latest_version()
        if not pypi_version:
            print("❌ Could not get current version")
            return 1
        
        new_version = utils.increment_version(pypi_version)
        
        if args.dry_run:
            print(f"🔍 DRY RUN: would increment {pypi_version} → {new_version}")
        else:
            success = utils.update_requirements_file(new_version)
            return 0 if success else 1
        
        return 0
    
    return 1


if __name__ == "__main__":
    sys.exit(main())