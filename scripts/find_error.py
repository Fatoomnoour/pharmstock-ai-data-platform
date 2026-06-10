import os

for root, dirs, files in os.walk('/usr/local/lib/python3.11/site-packages'):
    for f in files:
        if f.endswith('.py'):
            path = os.path.join(root, f)
            try:
                with open(path, 'r', encoding='utf-8', errors='ignore') as fh:
                    content = fh.read()
                    if 'Cannot read' in content and 'image.png' in content:
                        idx = content.find("Cannot read")
                        start = max(0, idx-100)
                        end = min(len(content), idx+200)
                        print(f"=== {path} ===")
                        print(content[start:end])
                        print()
            except:
                pass
