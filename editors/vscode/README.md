# Rustle for VS Code

Marks mistakes while you type and offers repairs, completes fields, tables and stages, and shows types on hover. All of
it comes from the `rustle` program, which has to be on the PATH, or named in the setting `rustle.path`.

To build and install it:

```
cd editors/vscode
npm install
npm run package
code --install-extension out/rustle.vsix
```
