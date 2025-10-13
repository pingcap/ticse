# Scripts

This directory contains utility scripts for the cloud-storage-engine project.

## list-bugfix-prs.py

A Python script to list all bug-fix PRs from the tikv/tikv repository after a specific commit.

### Usage

```bash
python3 scripts/list-bugfix-prs.py <commit-sha> [options]
```

### Examples

```bash
# List all bug-fix PRs after commit 50094f7d3
python3 scripts/list-bugfix-prs.py 50094f7d3

# Output in JSON format
python3 scripts/list-bugfix-prs.py 50094f7d3 --output json

# Fetch more results (default is 100)
python3 scripts/list-bugfix-prs.py 50094f7d3 --max-results 500
```

### Options

- `commit`: Commit SHA to start from (required)
- `--output {text,json}`: Output format (default: text)
- `--max-results MAX_RESULTS`: Maximum number of PRs to fetch (default: 100)

### Environment Variables

- `GITHUB_TOKEN`: Optional GitHub personal access token for higher API rate limits

### What it does

The script:
1. Fetches the commit date for the specified commit SHA from tikv/tikv repository
2. Searches for all merged pull requests after that date
3. Filters PRs that are bug fixes based on:
   - Label: `type/bug`, `bug`, `bugfix`, etc.
   - Title keywords: `fix`, `bug`, `bugfix`, `patch`
4. Displays the results in text or JSON format

### Output

The script outputs information about each bug-fix PR including:
- PR number and title
- URL to the PR
- Merge date
- Labels

### Rate Limiting

GitHub API has rate limits:
- **Without authentication**: 60 requests per hour
- **With authentication**: 5000 requests per hour

To avoid rate limiting, set the `GITHUB_TOKEN` environment variable:

```bash
export GITHUB_TOKEN=your_github_token
python3 scripts/list-bugfix-prs.py 50094f7d3
```
