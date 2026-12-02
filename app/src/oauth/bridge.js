// Adapted from xmlijian/fn-sync-linux-unofficial, commit 9c2a0d5, GPL-3.0.
(function () {
  var INTERNALS = {
    metadata: {
      currentWebview: { label: 'async-oauth' },
      currentWindow: { label: 'async-oauth' }
    },
    transformCallback: function (cb) {
      var id = Math.floor(Math.random() * 1e9);
      window['_' + id] = cb;
      return id;
    },
    invoke: function (cmd, args) {
      if (cmd !== 'put_auth_result' && cmd !== 'get_device_id') {
        return Promise.reject(new Error('Unsupported authorization command'));
      }
      return fetch('/__ipc', {
        method: 'POST',
        credentials: 'same-origin',
        headers: {
          'Content-Type': 'application/json',
          'X-FNSync-Transaction': '__FNSYNC_TRANSACTION__'
        },
        body: JSON.stringify({ cmd: cmd, args: args || {} })
      }).then(function (r) {
        return r.json().then(function (j) {
          if (!j.ok) throw new Error(j.error || 'Authorization failed');
          return j.value;
        });
      });
    }
  };
  // WebKit does not inject the globals that Tauri normally provides. The NAS
  // checks both this global and the async-oauth label before returning tokens.
  ['__FN_OAUTH_BRIDGE__', '__TAURI_INTERNALS__'].forEach(function (name) {
    Object.defineProperty(window, name, {
      configurable: true, writable: true, value: INTERNALS
    });
  });
})();
