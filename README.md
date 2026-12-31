# Fetchmark

Fetchmark saves files from web links to your computer. You can pause a download, resume it later, and find finished files in one folder.

## Install Fetchmark

Open [Fetchmark releases](https://github.com/Adnanoff029/Fetchmark/releases). Under **Assets** for the latest release, download the file for your computer. If the page is empty, the first release is still pending.

| Your computer | File to use |
| --- | --- |
| Mac with Apple silicon or an Intel processor | `Fetchmark-macOS.zip` |
| Windows, 64-bit Intel or AMD | `Fetchmark.exe` |
| Ubuntu 24.04 or Debian 13, 64-bit Intel or AMD | `Fetchmark-linux-amd64.deb` |

### Mac

1. Double-click **Fetchmark-macOS.zip** in Finder. If you already see **Fetchmark.app**, skip this step.
2. Drag **Fetchmark** into **Applications**.
3. Open **Applications** and double-click **Fetchmark**.

### Windows

1. Move **Fetchmark.exe** to a folder where you want to keep it, such as **Documents**.
2. Double-click **Fetchmark.exe** to open it. You can pin it to the taskbar for easy access.

The Windows app runs directly from this file. Keep it in place for next time.

### Ubuntu or Debian

1. Right-click **Fetchmark-linux-amd64.deb** and choose **Open With**. Select your software installer.
2. Click **Install** and enter your computer password if prompted.
3. Open the applications menu, search for **Fetchmark**, and launch it.

If your computer shows a security warning, check with the person who supplied the file before opening it. These builds have no verified publisher signature.

## Download your first file

1. In your browser, right-click the link to the file and choose **Copy Link** or **Copy link address**.
2. Open Fetchmark and paste the link into **Paste a download URL**.
3. **Leave Save as blank** to let Fetchmark choose the filename and extension. To choose your own, enter the full name, such as `Report.pdf`.
4. Click **Download**. When the status says **Completed**, click **Open folder** to see your file.

New installations save files in **Downloads → Fetchmark**. If you upgraded from Downloader, Fetchmark continues to use **Downloads → Downloader**. If a file already has the same name, automatic naming adds a number, such as `Report (2).pdf`.

## Common questions

**Can I close the app during a download?** Yes. Reopen Fetchmark, select **Paused**, and click the play button beside the file to resume.

**Why did I get a web page instead of the file?** Copy the link from the website’s download button. A link to the page that describes the file may save the page itself.

**Will Remove from history delete my file?** Your file stays in the download folder. To delete it, use **Open folder** and move the file to the Trash or Recycle Bin.

## For developers

See the [desktop build and release guide](Frontend/README.md) and the [Go backend guide](Backend/README.md).
