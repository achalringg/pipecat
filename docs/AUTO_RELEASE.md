# Smart Auto-Release System

This document describes the automated Pipecat release and deployment system that eliminates manual version coordination and ensures reliable deployments.

## Overview

The smart auto-release system automatically handles:
- ✅ Version detection and incrementation
- ✅ PyPI package publishing
- ✅ Requirements file updates
- ✅ Deployment coordination
- ✅ Error handling and rollback

## How It Works

### 1. Intelligent Release Detection

When a PR is merged to `dv-stage`, the system:

1. **Checks for `src/pipecat` changes** - Only releases when core package changes
2. **Compares versions** between PyPI and `remote-requirements.txt`
3. **Makes smart decisions**:
   - ✅ **Auto-release**: If versions match (developer didn't handle versioning)
   - ⏭️ **Skip**: If versions differ (developer already updated version)
   - ⏭️ **Skip**: If no `src/pipecat` changes

### 2. Automated Release Process

When auto-release is needed:

```mermaid
graph LR
    A[PR Merged] --> B[Detect Changes]
    B --> C[Compare Versions]
    C --> D[Auto-increment Version]
    D --> E[Build Package]
    E --> F[Publish to PyPI]
    F --> G[Update Requirements]
    G --> H[Commit & Push]
    H --> I[Trigger Deployment]
```

### 3. Enhanced Deployment

The deployment workflow now includes:
- 🔍 **PyPI Package Verification** - Ensures package is available before deployment
- ⏳ **Retry Logic** - Handles PyPI delays with exponential backoff
- 🔍 **Deployment Validation** - Verifies pods are running and healthy
- 📦 **Version Verification** - Confirms correct package version is deployed

## Developer Experience

### New Workflow (Super Simple!)

```bash
# Developer workflow - exactly the same as before!
git checkout feat/my-feature
# Make changes to src/pipecat
git commit -m "Add awesome feature"
git push origin feat/my-feature
# Create PR to dv-stage → Click "Merge"
# 🤖 Everything else happens automatically!
```

### What Happens Automatically

1. **Smart Detection**: System detects `src/pipecat` changes
2. **Version Check**: Compares PyPI vs requirements.txt versions
3. **Auto-Release** (if needed):
   - Increments version (e.g., `0.0.74.dev613` → `0.0.74.dev614`)
   - Builds and publishes to PyPI
   - Updates `remote-requirements.txt`
   - Adds commit to dv-stage
4. **Deployment**: Existing CI/CD runs with verified package availability

### What Developers See

#### PR Comments
The system adds helpful comments to your PRs:

**Auto-Release Success:**
```
🚀 Auto-Release Successful!

📦 New Version: 0.0.74.dev614
🔗 PyPI: https://pypi.org/project/dv-pipecat-ai/0.0.74.dev614/
📝 Updated: examples/ringg-chatbot/remote-requirements.txt

✅ Deployment will proceed automatically with the new version.
```

**Skipped (Developer Handled):**
```
🤖 Auto-Release Status: Skipped

Reason: Developer already updated version (PyPI: 0.0.74.dev613, Requirements: 0.0.74.dev614)

Existing deployment will proceed with current version.
```

## Setup Instructions

### 1. PyPI Authentication

Choose one of these approaches:

#### Option A: Trusted Publisher (Recommended)
1. Go to https://pypi.org/manage/account/publishing/
2. Add trusted publisher for `dv-pipecat-ai`:
   - **Owner**: `Stonkr`
   - **Repository**: `pipecat`
   - **Workflow**: `smart-auto-release.yml`
   - **Environment**: (leave blank)

#### Option B: API Token
1. Generate PyPI API token at https://pypi.org/manage/account/token/
2. Limit scope to `dv-pipecat-ai` project
3. Add to GitHub secrets as `PYPI_API_TOKEN`

### 2. Enable Workflows

The workflows are already created and will activate automatically:
- `.github/workflows/smart-auto-release.yml` - Auto-release on PR merge
- `.github/workflows/github.yml` - Enhanced deployment with verification

## Workflows

### Smart Auto-Release Workflow

**Trigger**: PR merged to `dv-stage`

**Steps**:
1. Check for `src/pipecat` changes
2. Get PyPI and requirements.txt versions
3. Decide: Auto-release or Skip
4. If auto-release:
   - Increment version
   - Build package
   - Publish to PyPI
   - Update requirements.txt
   - Commit and push
5. Add PR comment with status

### Enhanced Deployment Workflow

**Trigger**: Push to `dv-stage` or `dv-main`

**Enhancements**:
1. **PyPI Package Verification**:
   - Checks package availability with retry logic
   - Waits up to 5 minutes for PyPI propagation
   - Fails deployment if package not available
2. **Deployment Validation**:
   - Verifies all pods are ready
   - Checks deployment health
   - Validates package versions in running pods
3. **Better Error Handling**:
   - Clear error messages
   - Kubernetes event logging
   - Detailed failure diagnostics

## Manual Operations

### Check Version Status
```bash
# Use the version utilities script
cd scripts
python version-utils.py info --json

# Output:
{
  "package_name": "dv-pipecat-ai",
  "pypi_version": "0.0.74.dev613",
  "requirements_version": "0.0.74.dev613",
  "needs_release": true,
  "reason": "Versions match - auto-bump needed",
  "next_version": "0.0.74.dev614"
}
```

### Manual Version Update
```bash
# If you need to manually update the version
python scripts/version-utils.py update 0.0.74.dev615
```

### Force Release (Emergency)
```bash
# For emergency releases, you can still do manual process:
rm -rf dist
python -m build
twine upload dist/*
python scripts/version-utils.py update 0.0.74.dev616
git add examples/ringg-chatbot/remote-requirements.txt
git commit -m "Emergency release 0.0.74.dev616"
git push origin dv-stage
```

## Troubleshooting

### Common Issues

#### 1. "Package not available on PyPI"
**Cause**: Auto-release workflow failed or PyPI is slow
**Solution**: 
- Check auto-release workflow logs
- Manually publish if needed
- PyPI can take up to 5 minutes to propagate

#### 2. "Version mismatch"
**Cause**: Developer manually updated version incorrectly
**Solution**:
```bash
python scripts/version-utils.py check
# Fix the version in remote-requirements.txt to match PyPI
```

#### 3. "Deployment validation failed"
**Cause**: Pods not starting correctly
**Solution**:
- Check Kubernetes logs: `kubectl logs -l app.kubernetes.io/name=dv-pipecat`
- Verify package dependencies
- Check resource limits

### Monitoring

#### GitHub Actions
- Monitor workflow runs in GitHub Actions tab
- Check PR comments for release status
- Review deployment logs for issues

#### Version Consistency
```bash
# Regular health check
python scripts/version-utils.py check
```

#### Kubernetes Health
```bash
# Check deployment status
kubectl get deployments -l app.kubernetes.io/name=dv-pipecat
kubectl get pods -l app.kubernetes.io/name=dv-pipecat
```

## Benefits

### For Developers
- 🎯 **Zero overhead**: Same workflow as before
- 🛡️ **Error prevention**: No more forgotten version updates
- 🚀 **Faster releases**: No manual coordination needed
- 📊 **Visibility**: Clear status in PR comments

### For Operations
- 🔄 **Consistency**: Every release follows same process
- 🔍 **Reliability**: Package availability verified before deployment
- 📈 **Observability**: Complete audit trail of all releases
- 🚨 **Error handling**: Automatic rollback capabilities

### For Product
- ⚡ **Speed**: Faster feature delivery
- 🎯 **Quality**: Reduced human error
- 📊 **Predictability**: Consistent release timeline
- 🔧 **Maintenance**: Lower operational overhead

## Migration Notes

### Backwards Compatibility
- ✅ Existing manual process still works if needed
- ✅ No changes required to developer workflow
- ✅ Gradual adoption possible

### Rollout Plan
1. **Phase 1**: Deploy workflows (done)
2. **Phase 2**: Test with development releases
3. **Phase 3**: Monitor and iterate
4. **Phase 4**: Full adoption

### Rollback Plan
If issues arise, the system can be temporarily disabled by:
1. Rename workflow files to `.disabled`
2. Continue with manual releases
3. Re-enable when ready

## Advanced Configuration

### Version Increment Logic
The system automatically increments the dev version number:
- `0.0.74.dev613` → `0.0.74.dev614`
- `0.0.74.dev999` → `0.0.74.dev1000`

### Workflow Customization
Edit `.github/workflows/smart-auto-release.yml` to:
- Change retry timeouts
- Modify notification messages
- Add custom validation steps
- Integrate with external systems

### Package Name Changes
If you need to change the package name:
1. Update `PACKAGE_NAME` in the workflow
2. Update the script default in `version-utils.py`
3. Test with a few releases

This smart auto-release system transforms your error-prone manual process into a reliable, automated pipeline that respects developer preferences while eliminating coordination overhead.