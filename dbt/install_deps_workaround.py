import os
import shutil
import subprocess
import tempfile

src_dir = r"D:\de_project\olist-ae-portfolio\dbt"

print("Starting workaround for os error 32...")
try:
    with tempfile.TemporaryDirectory() as temp_dir:
        print(f"1. Copying project to a safe temporary directory: {temp_dir}...")
        
        # Copy files to temp directory
        for item in os.listdir(src_dir):
            if item in ('dbt_packages', 'target', '.venv', 'logs', 'install_deps_workaround.py'):
                continue
            s = os.path.join(src_dir, item)
            d = os.path.join(temp_dir, item)
            if os.path.isdir(s):
                shutil.copytree(s, d)
            else:
                shutil.copy2(s, d)
                
        print("2. Running dbt deps in the safe directory (away from VS Code file watchers)...")
        # Run dbt deps in the temp dir
        result = subprocess.run(["dbt", "deps"], cwd=temp_dir, capture_output=True, text=True)
        if result.returncode != 0:
            print("dbt deps failed:")
            print(result.stdout)
            print(result.stderr)
            exit(1)
            
        print("3. Success! Copying the installed packages back to your project...")
        dest_packages = os.path.join(src_dir, "dbt_packages")
        if os.path.exists(dest_packages):
            try:
                shutil.rmtree(dest_packages)
            except Exception as e:
                print(f"Warning: could not remove old dbt_packages folder. Error: {e}")
        
        src_packages = os.path.join(temp_dir, "dbt_packages")
        if os.path.exists(src_packages):
            shutil.copytree(src_packages, dest_packages)
            print("\n✅ All packages installed successfully and moved back to D:\\de_project\\olist-ae-portfolio\\dbt\\dbt_packages!")
        else:
            print("Failed: dbt_packages folder was not created.")
except Exception as e:
    print(f"An error occurred: {e}")
