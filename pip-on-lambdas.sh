# Install packages on lambdas directories

# PATH hack to remove directory in PATH, seems a bug in
# act image.
# Thanks https://stackoverflow.com/a/13135333/1259982
echo $PATH
export PATH=$(p=$(echo $PATH | tr ":" "\n" | grep -v "\"" | tr "\n" ":"); echo ${p%:})
echo $PATH

# Lambda directories are the ones with a tracked requirements.txt. Listing them
# from git, before anything is deleted or installed, keeps the loop from walking
# into package directories that it removes or creates along the way.
for req in $(git ls-files 'cbers2stac/*requirements.txt'); do
    (
        cd "$(dirname "$req")" || exit 1
        # Remove packages from the previous run (untracked files and directories)
        git ls-files --others | xargs -r rm -f
        git ls-files --others --directory | xargs -r rm -rf
        pip install -r requirements.txt -t .
    )
done
