/* Thin REST client for the Distributed Job Scheduler API. */

const Api = (() => {
  const TOKEN_STORAGE_KEY = 'djs_token';
  const LEGACY_TOKEN_STORAGE_KEYS = ['access_token', 'token', 'jwt_token'];
  let baseUrl = localStorage.getItem('djs_api_base') || 'http://127.0.0.1:8000';
  let token = readStoredToken();

  function normalizeToken(value) {
    if (!value) return null;
    let normalized = String(value).trim();
    if (!normalized) return null;

    if (
      (normalized.startsWith('"') && normalized.endsWith('"')) ||
      (normalized.startsWith("'") && normalized.endsWith("'"))
    ) {
      normalized = normalized.slice(1, -1).trim();
    }

    normalized = normalized.replace(/^Bearer\s+/i, '').trim();
    return normalized || null;
  }

  function readStoredToken() {
    const storedPrimaryToken = localStorage.getItem(TOKEN_STORAGE_KEY);
    const primaryToken = normalizeToken(storedPrimaryToken);
    if (primaryToken) {
      if (storedPrimaryToken !== primaryToken) {
        localStorage.setItem(TOKEN_STORAGE_KEY, primaryToken);
      }
      return primaryToken;
    }

    for (const key of LEGACY_TOKEN_STORAGE_KEYS) {
      const legacyToken = normalizeToken(localStorage.getItem(key));
      if (legacyToken) {
        localStorage.setItem(TOKEN_STORAGE_KEY, legacyToken);
        return legacyToken;
      }
    }
    return null;
  }

  function setBaseUrl(url) {
    baseUrl = url.replace(/\/$/, '');
    localStorage.setItem('djs_api_base', baseUrl);
  }

  function setToken(t) {
    token = normalizeToken(t);
    if (token) localStorage.setItem(TOKEN_STORAGE_KEY, token);
    else localStorage.removeItem(TOKEN_STORAGE_KEY);
  }

  function getToken() {
    token = readStoredToken();
    return token;
  }
  function getBaseUrl() { return baseUrl; }

  async function request(method, path, body) {
    const headers = { 'Content-Type': 'application/json' };
    const authToken = getToken();
    if (authToken) headers['Authorization'] = `Bearer ${authToken}`;
    let res;
    try {
      res = await fetch(baseUrl + path, {
        method,
        headers,
        body: body !== undefined ? JSON.stringify(body) : undefined,
      });
    } catch (e) {
      throw new ApiError(0, 'NETWORK_ERROR', `Could not reach API at ${baseUrl}. Is the server running?`);
    }
    if (res.status === 204) return null;
    let data = null;
    try { data = await res.json(); } catch (e) { /* empty body */ }
    if (!res.ok) {
      let msg = data && data.error ? data.error.message : `Request failed (${res.status})`;
      const validationErrors = data && data.error && data.error.details && data.error.details.errors;
      if (Array.isArray(validationErrors) && validationErrors.length) {
        msg = validationErrors.map(err => {
          const loc = Array.isArray(err.loc) ? err.loc.filter(part => part !== 'body').join('.') : '';
          return loc ? `${loc}: ${err.msg}` : err.msg;
        }).join('; ');
      }
      throw new ApiError(res.status, data && data.error ? data.error.code : 'ERROR', msg);
    }
    return data;
  }

  class ApiError extends Error {
    constructor(status, code, message) {
      super(message);
      this.status = status;
      this.code = code;
    }
  }

  return {
    setBaseUrl, getBaseUrl, setToken, getToken, ApiError,
    get: (path) => request('GET', path),
    post: (path, body) => request('POST', path, body),
    patch: (path, body) => request('PATCH', path, body),
    del: (path) => request('DELETE', path),
  };
})();
