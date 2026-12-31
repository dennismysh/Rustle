// Starts `rustle lsp`, which does all the work.
const vscode = require('vscode');
const { LanguageClient } = require('vscode-languageclient/node');

let client;
// Starting and stopping, one after another.
let busy = Promise.resolve();

async function start() {
  const settings = vscode.workspace.getConfiguration('rustle');
  const command = settings.get('path') || 'rustle';
  const starting = new LanguageClient(
    'rustle',
    'Rustle',
    { command, args: ['lsp'] },
    {
      documentSelector: [{ language: 'rustle' }],
      initializationOptions: { schema: settings.get('schema') },
      // A schema can change outside the editor.
      synchronize: { fileEvents: vscode.workspace.createFileSystemWatcher('**/*.rustle') },
    },
  );
  try {
    await starting.start();
    client = starting;
  } catch (e) {
    const said = vscode.window.showErrorMessage(`Rustle: can't start \`${command} lsp\`: ${e.message}`, 'Open settings');
    said.then((pick) => pick && vscode.commands.executeCommand('workbench.action.openSettings', 'rustle.path'));
  }
}

async function stop() {
  const old = client;
  client = undefined;
  // One that has crashed can't be stopped. That mustn't keep the next one from starting.
  await old?.stop().catch(() => {});
}

exports.activate = async (context) => {
  context.subscriptions.push(
    vscode.workspace.onDidChangeConfiguration((e) => {
      if (e.affectsConfiguration('rustle')) busy = busy.then(stop).then(start);
    }),
  );
  busy = busy.then(start);
  await busy;
};

exports.deactivate = () => busy.then(stop);
