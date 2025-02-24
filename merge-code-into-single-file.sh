#!/bin/bash

# Name of the output file
OUTPUT_FILE="merged_code.txt"

# Clear or create the output file
> "$OUTPUT_FILE"

# List of file extensions to include
extensions=("py" "js" "ts" "jsx" "tsx" "rs" "ex" "exs" "go" "java" "c" "cpp" "h" "hpp" "cs" "rb" "php" "html" "css" "kt" "swift" "scala" "sh" "pl" "r" "lua" "m" "erl" "hs")

# Check if we're in a git repository
if git rev-parse --is-inside-work-tree > /dev/null 2>&1; then
    # Use git ls-files to get all tracked files and untracked files not ignored by .gitignore
    files=$(git ls-files --cached --others --exclude-standard -- \
        'src/pipecat' \
        ':!src/pipecat/processors/frameworks/**' \
        ':!src/pipecat/processors/gstreamer/**' \
        ':!src/pipecat/processors/transports/services/**' \
        ':!src/pipecat/processors/tests/**' \
        ':!src/pipecat/services/**' \
        'src/pipecat/services/google' \
        'src/pipecat/services/ai_service.py' \
        'src/pipecat/services/azure.py' \
        'src/pipecat/services/elevenlabs.py' \
        'src/pipecat/services/deepgram.py' \
        'src/pipecat/services/openai.py')
else
    # If not in a git repository, fall back to find
    files=$(find . -type f)
fi

# Iterate through all files
echo "$files" | while read -r file; do
    # Get the file extension
    extension="${file##*.}"
    
    # Check if the file extension is in our list
    if [[ " ${extensions[*]} " == *" $extension "* ]]; then
        # Check if the file is empty
        if [ ! -s "$file" ]; then
            echo "Skipping empty file: $file"
            continue  # Skip to the next file
        fi
        # Write the filename to the output file
        echo "File: $file" >> "$OUTPUT_FILE"
        echo "" >> "$OUTPUT_FILE"
        
        # Append the file content to the output file
        grep -vE "(Copyright|SPDX-License-Identifier|^#$)" "$file" >> "$OUTPUT_FILE"
        
        # Add a separator between files
        echo -e "\n\n--- End of $file ---\n\n" >> "$OUTPUT_FILE"
    fi
done

echo "All code has been merged into $OUTPUT_FILE"