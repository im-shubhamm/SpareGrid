SpareGrid worker for macOS
=========================

Prerequisite: Python 3.10 or newer.

1. Unzip the download.
2. Open Start SpareGrid.command.
3. Enter the coordinator URL, a name for your computer, and the one-time
   pairing code from the pool owner. Ask the owner for a reachable HTTPS
   URL. A localhost URL only works on the owner's computer.
4. Choose whether to install Pillow for image processing. If you skip it,
   the worker accepts compression and checksum jobs.
5. Leave the Terminal window open. The worker waits when the system load
   is high. Open Pause or Resume Sharing.command to toggle sharing, or
   press Ctrl+C in the worker window to stop it entirely.

The pairing credential lives in ~/Library/Application Support/SpareGrid.
The pool owner's password is not needed. This package is a script bundle,
not a signed macOS application.

Optional C builds
-----------------
Start Docker and open Start with C Builds.command. Confirm that you want
to accept C builds. The launcher builds the compiler image and enables
standalone source and project ZIP jobs for that worker session. Programs
are compiled for Linux and returned to the submitter. The worker does
not run the compiled programs.
