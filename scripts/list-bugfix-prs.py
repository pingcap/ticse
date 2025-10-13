#!/usr/bin/env python3
"""
Script to list all bug-fix PRs from tikv/tikv repository after a specific commit.
"""

import argparse
import json
import os
import sys
import urllib.request
import urllib.error
from datetime import datetime
from typing import List, Dict, Optional


GITHUB_API_BASE = "https://api.github.com"
TIKV_REPO = "tikv/tikv"


def get_auth_header() -> Dict[str, str]:
    """Get authentication header if GITHUB_TOKEN is set."""
    token = os.environ.get('GITHUB_TOKEN')
    if token:
        return {'Authorization': f'token {token}'}
    return {}


def get_commit_date(commit_sha: str) -> Optional[str]:
    """
    Get the commit date for a specific commit SHA.
    
    Args:
        commit_sha: The commit SHA to look up
        
    Returns:
        ISO 8601 formatted date string or None if not found
    """
    url = f"{GITHUB_API_BASE}/repos/{TIKV_REPO}/commits/{commit_sha}"
    
    try:
        request = urllib.request.Request(url)
        request.add_header('Accept', 'application/vnd.github.v3+json')
        
        # Add authentication if available
        for key, value in get_auth_header().items():
            request.add_header(key, value)
        
        with urllib.request.urlopen(request) as response:
            data = json.loads(response.read().decode())
            return data['commit']['committer']['date']
    except urllib.error.HTTPError as e:
        print(f"Error fetching commit {commit_sha}: {e.code} {e.reason}", file=sys.stderr)
        if e.code == 403:
            print("Hint: Set GITHUB_TOKEN environment variable for higher rate limits", file=sys.stderr)
        return None
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        return None


def get_merged_prs(since_date: str, page: int = 1, per_page: int = 100) -> List[Dict]:
    """
    Get merged PRs from the tikv/tikv repository since a specific date.
    
    Args:
        since_date: ISO 8601 formatted date string
        page: Page number for pagination
        per_page: Number of results per page
        
    Returns:
        List of PR dictionaries
    """
    # Search for merged PRs since the date
    import urllib.parse
    query = f"repo:{TIKV_REPO} is:pr is:merged merged:>={since_date}"
    url = f"{GITHUB_API_BASE}/search/issues?q={urllib.parse.quote(query)}&sort=created&order=asc&page={page}&per_page={per_page}"
    
    try:
        request = urllib.request.Request(url)
        request.add_header('Accept', 'application/vnd.github.v3+json')
        
        # Add authentication if available
        for key, value in get_auth_header().items():
            request.add_header(key, value)
        
        with urllib.request.urlopen(request) as response:
            data = json.loads(response.read().decode())
            return data.get('items', [])
    except urllib.error.HTTPError as e:
        print(f"Error fetching PRs: {e.code} {e.reason}", file=sys.stderr)
        if e.code == 403:
            print("Hint: Set GITHUB_TOKEN environment variable for higher rate limits", file=sys.stderr)
        return []
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        return []


def is_bugfix_pr(pr: Dict) -> bool:
    """
    Determine if a PR is a bug fix based on labels and title.
    
    Args:
        pr: PR dictionary from GitHub API
        
    Returns:
        True if the PR is a bug fix, False otherwise
    """
    # Check labels
    labels = [label['name'].lower() for label in pr.get('labels', [])]
    bugfix_labels = ['bug', 'bugfix', 'bug-fix', 'type/bug', 'type/bugfix']
    
    if any(label in bugfix_labels for label in labels):
        return True
    
    # Check title for bug fix keywords
    title = pr.get('title', '').lower()
    bugfix_keywords = ['fix', 'bug', 'bugfix', 'patch']
    
    if any(keyword in title for keyword in bugfix_keywords):
        return True
    
    return False


def format_pr_info(pr: Dict) -> str:
    """
    Format PR information for output.
    
    Args:
        pr: PR dictionary from GitHub API
        
    Returns:
        Formatted string with PR information
    """
    number = pr['number']
    title = pr['title']
    url = pr['html_url']
    merged_at = pr.get('closed_at', 'N/A')
    labels = ', '.join([label['name'] for label in pr.get('labels', [])])
    
    return f"#{number}: {title}\n  URL: {url}\n  Merged: {merged_at}\n  Labels: {labels}\n"


def main():
    parser = argparse.ArgumentParser(
        description='List all bug-fix PRs from tikv/tikv repository after a specific commit.'
    )
    parser.add_argument(
        'commit',
        help='Commit SHA to start from (e.g., 50094f7d3)'
    )
    parser.add_argument(
        '--output',
        choices=['text', 'json'],
        default='text',
        help='Output format (default: text)'
    )
    parser.add_argument(
        '--max-results',
        type=int,
        default=100,
        help='Maximum number of PRs to fetch (default: 100)'
    )
    
    args = parser.parse_args()
    
    # Get the commit date
    print(f"Fetching commit date for {args.commit}...", file=sys.stderr)
    commit_date = get_commit_date(args.commit)
    
    if not commit_date:
        print(f"Could not find commit {args.commit} in {TIKV_REPO}", file=sys.stderr)
        sys.exit(1)
    
    print(f"Commit date: {commit_date}", file=sys.stderr)
    print(f"Fetching merged PRs after this date...", file=sys.stderr)
    
    # Get all merged PRs after the commit date
    all_prs = []
    page = 1
    per_page = 100
    
    while len(all_prs) < args.max_results:
        prs = get_merged_prs(commit_date, page=page, per_page=per_page)
        if not prs:
            break
        all_prs.extend(prs)
        page += 1
        
        if len(prs) < per_page:
            break
    
    # Filter for bug-fix PRs
    bugfix_prs = [pr for pr in all_prs if is_bugfix_pr(pr)]
    
    print(f"Found {len(bugfix_prs)} bug-fix PRs out of {len(all_prs)} total merged PRs\n", file=sys.stderr)
    
    # Output results
    if args.output == 'json':
        output = [{
            'number': pr['number'],
            'title': pr['title'],
            'url': pr['html_url'],
            'merged_at': pr.get('closed_at'),
            'labels': [label['name'] for label in pr.get('labels', [])]
        } for pr in bugfix_prs]
        print(json.dumps(output, indent=2))
    else:
        print("Bug-fix PRs after commit {}:\n".format(args.commit))
        for pr in bugfix_prs:
            print(format_pr_info(pr))


if __name__ == '__main__':
    main()
