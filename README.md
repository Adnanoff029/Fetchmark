# Downloader

Downloader saves files from web links to your computer. You can pause a download, resume it later, and find finished files in one folder.

## Install Downloader

Choose the download for your computer below. Each link points to the latest published version. You only need one file.

| Your computer | File to use |
| --- | --- |
| Mac with Apple silicon or an Intel processor | [Download for Mac](https://github.com/Adnanoff029/Downloader/releases/latest/download/Downloader-macOS.zip) |
| Windows, 64-bit Intel or AMD | [Download for Windows](https://github.com/Adnanoff029/Downloader/releases/latest/download/Downloader.exe) |
| Ubuntu 24.04 or Debian 13, 64-bit Intel or AMD | [Download for Linux](https://github.com/Adnanoff029/Downloader/releases/latest/download/Downloader-linux-amd64.deb) |

You can also open [GitHub Releases](https://github.com/Adnanoff029/Downloader/releases) and choose your file under **Assets**. If the page is empty, the first version is still awaiting publication. GitHub's **Code → Download ZIP** and **Source code** links contain the project files for developers.

### Mac

1. Double-click **Downloader-macOS.zip** in Finder. If you already see **Downloader.app**, skip this step.
2. Drag **Downloader** into **Applications**.
3. Open **Applications** and double-click **Downloader**.

### Windows

1. Move **Downloader.exe** to a folder where you want to keep it, such as **Documents**.
2. Double-click **Downloader.exe** to open it. You can pin it to the taskbar for easy access.

The Windows app runs directly from this file. Keep it in place for next time.

### Ubuntu or Debian

1. Right-click **Downloader-linux-amd64.deb** and choose **Open With**. Select your software installer.
2. Click **Install** and enter your computer password if prompted.
3. Open the applications menu, search for **Downloader**, and launch it.

If your computer shows a security warning, check with the person who supplied the file before opening it. These builds have no verified publisher signature.

## Download your first file

1. In your browser, right-click the link to the file and choose **Copy Link** or **Copy link address**.
2. Open Downloader and paste the link into **Paste a download URL**.
3. **Leave Save as blank** to let Downloader choose the filename and extension. To choose your own, enter the full name, such as `Report.pdf`.
4. Click **Download**. When the status says **Completed**, click **Open folder** to see your file.

Your files are in **Downloads → Downloader**. If a file already has the same name, automatic naming adds a number, such as `Report (2).pdf`.

## Common questions

**Can I close the app during a download?** Yes. Reopen Downloader, select **Paused**, and click the play button beside the file to resume.

**Why did I get a web page instead of the file?** Copy the link from the website’s download button. A link to the page that describes the file may save the page itself.

**Will Remove from history delete my file?** Your file stays in the download folder. To delete it, use **Open folder** and move the file to the Trash or Recycle Bin.

## For developers

See the [desktop build and release guide](Frontend/README.md) and the [Go backend guide](Backend/README.md).
