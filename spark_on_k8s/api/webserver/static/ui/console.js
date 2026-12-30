// \0rolldown/runtime.js
var e = (e, t) => () => (t || (e((t = { exports: {} }).exports, t, t.exports), e = null), t.exports), t = /* @__PURE__ */ e(((e) => {
	var t = Symbol.for("react.transitional.element"), n = Symbol.for("react.portal"), r = Symbol.for("react.fragment"), i = Symbol.for("react.strict_mode"), a = Symbol.for("react.profiler"), o = Symbol.for("react.consumer"), s = Symbol.for("react.context"), c = Symbol.for("react.forward_ref"), l = Symbol.for("react.suspense"), u = Symbol.for("react.memo"), d = Symbol.for("react.lazy"), f = Symbol.for("react.activity"), p = Symbol.for("react.view_transition"), m = Symbol.iterator, h = {
		isMounted: function() {
			return !1;
		},
		enqueueForceUpdate: function() {},
		enqueueReplaceState: function() {},
		enqueueSetState: function() {}
	}, g = Object.assign, _ = {};
	function v(e, t, n) {
		this.props = e, this.context = t, this.refs = _, this.updater = n || h;
	}
	v.prototype.isReactComponent = {}, v.prototype.setState = function(e, t) {
		if (typeof e != "object" && typeof e != "function" && e != null) throw Error("takes an object of state variables to update or a function which returns an object of state variables.");
		this.updater.enqueueSetState(this, e, t, "setState");
	}, v.prototype.forceUpdate = function(e) {
		this.updater.enqueueForceUpdate(this, e, "forceUpdate");
	};
	function y() {}
	y.prototype = v.prototype;
	function b(e, t, n) {
		this.props = e, this.context = t, this.refs = _, this.updater = n || h;
	}
	var x = b.prototype = new y();
	x.constructor = b, g(x, v.prototype), x.isPureReactComponent = !0;
	var S = Array.isArray;
	function C() {}
	var w = {
		H: null,
		A: null,
		T: null,
		S: null
	}, T = Object.prototype.hasOwnProperty;
	function E(e, n, r) {
		var i = r.ref;
		return {
			$$typeof: t,
			type: e,
			key: n,
			ref: i === void 0 ? null : i,
			props: r
		};
	}
	function ee(e) {
		return typeof e == "object" && !!e && e.$$typeof === t;
	}
	var D = /\/+/g;
	function te(e, t) {
		return typeof e == "object" && e && e.key != null ? function(e) {
			var t = {
				"=": "=0",
				":": "=2"
			};
			return "$" + e.replace(/[=:]/g, function(e) {
				return t[e];
			});
		}("" + e.key) : t.toString(36);
	}
	function O(e) {
		switch (e.status) {
			case "fulfilled": return e.value;
			case "rejected": throw e.reason;
			default: switch (typeof e.status == "string" ? e.then(C, C) : (e.status = "pending", e.then(function(t) {
				e.status === "pending" && (e.status = "fulfilled", e.value = t);
			}, function(t) {
				e.status === "pending" && (e.status = "rejected", e.reason = t);
			})), e.status) {
				case "fulfilled": return e.value;
				case "rejected": throw e.reason;
			}
		}
		throw e;
	}
	function k(e, r, i, a, o) {
		var s = typeof e;
		(s === "undefined" || s === "boolean") && (e = null);
		var c = !1;
		if (e === null) c = !0;
		else switch (s) {
			case "bigint":
			case "string":
			case "number":
				c = !0;
				break;
			case "object": switch (e.$$typeof) {
				case t:
				case n:
					c = !0;
					break;
				case d: return c = e._init, k(c(e._payload), r, i, a, o);
			}
		}
		if (c) return o = o(e), c = a === "" ? "." + te(e, 0) : a, S(o) ? (i = "", c != null && (i = c.replace(D, "$&/") + "/"), k(o, r, i, "", function(e) {
			return e;
		})) : o != null && (ee(o) && (o = function(e, t) {
			return E(e.type, t, e.props);
		}(o, i + (o.key == null || e && e.key === o.key ? "" : ("" + o.key).replace(D, "$&/") + "/") + c)), r.push(o)), 1;
		c = 0;
		var l = a === "" ? "." : a + ":";
		if (S(e)) for (var u = 0; u < e.length; u++) a = e[u], s = l + te(a, u), c += k(a, r, i, s, o);
		else if (typeof (u = function(e) {
			return typeof e != "object" || !e ? null : typeof (e = m && e[m] || e["@@iterator"]) == "function" ? e : null;
		}(e)) == "function") for (e = u.call(e), u = 0; !(a = e.next()).done;) a = a.value, s = l + te(a, u++), c += k(a, r, i, s, o);
		else if (s === "object") {
			if (typeof e.then == "function") return k(O(e), r, i, a, o);
			throw r = String(e), Error("Objects are not valid as a React child (found: " + (r === "[object Object]" ? "object with keys {" + Object.keys(e).join(", ") + "}" : r) + "). If you meant to render a collection of children, use an array instead.");
		}
		return c;
	}
	function A(e, t, n) {
		if (e == null) return e;
		var r = [], i = 0;
		return k(e, r, "", "", function(e) {
			return t.call(n, e, i++);
		}), r;
	}
	function ne(e) {
		if (e._status === -1) {
			var t = (0, e._result)();
			t.then(function(n) {
				(e._status === 0 || e._status === -1) && (e._status = 1, e._result = n, t.status === void 0 && (t.status = "fulfilled", t.value = n));
			}, function(n) {
				(e._status === 0 || e._status === -1) && (e._status = 2, e._result = n, t.status === void 0 && (t.status = "rejected", t.reason = n));
			}), e._status === -1 && (e._status = 0, e._result = t);
		}
		if (e._status === 1) return e._result.default;
		throw e._result;
	}
	var j = typeof reportError == "function" ? reportError : function(e) {
		if (typeof window == "object" && typeof window.ErrorEvent == "function") {
			var t = new window.ErrorEvent("error", {
				bubbles: !0,
				cancelable: !0,
				message: typeof e == "object" && e && typeof e.message == "string" ? String(e.message) : String(e),
				error: e
			});
			if (!window.dispatchEvent(t)) return;
		} else if (typeof process == "object" && typeof process.emit == "function") {
			process.emit("uncaughtException", e);
			return;
		}
		console.error(e);
	};
	function re(e) {
		var t = w.T, n = {};
		n.types = t === null ? null : t.types, w.T = n;
		try {
			var r = e(), i = w.S;
			i !== null && i(n, r), typeof r == "object" && r && typeof r.then == "function" && r.then(C, j);
		} catch (e) {
			j(e);
		} finally {
			t !== null && n.types !== null && (t.types = n.types), w.T = t;
		}
	}
	function ie(e) {
		var t = w.T;
		if (t !== null) {
			var n = t.types;
			n === null ? t.types = [e] : n.indexOf(e) === -1 && n.push(e);
		} else re(ie.bind(null, e));
	}
	var M = {
		map: A,
		forEach: function(e, t, n) {
			A(e, function() {
				t.apply(this, arguments);
			}, n);
		},
		count: function(e) {
			var t = 0;
			return A(e, function() {
				t++;
			}), t;
		},
		toArray: function(e) {
			return A(e, function(e) {
				return e;
			}) || [];
		},
		only: function(e) {
			if (!ee(e)) throw Error("React.Children.only expected to receive a single React element child.");
			return e;
		}
	};
	e.Activity = f, e.Children = M, e.Component = v, e.Fragment = r, e.Profiler = a, e.PureComponent = b, e.StrictMode = i, e.Suspense = l, e.ViewTransition = p, e.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE = w, e.__COMPILER_RUNTIME = {
		__proto__: null,
		c: function(e) {
			return w.H.useMemoCache(e);
		}
	}, e.addTransitionType = ie, e.cache = function(e) {
		return function() {
			return e.apply(null, arguments);
		};
	}, e.cacheSignal = function() {
		return null;
	}, e.cloneElement = function(e, t, n) {
		if (e == null) throw Error("The argument must be a React element, but you passed " + e + ".");
		var r = g({}, e.props), i = e.key;
		if (t != null) for (a in t.key !== void 0 && (i = "" + t.key), t) !T.call(t, a) || a === "key" || a === "__self" || a === "__source" || a === "ref" && t.ref === void 0 || (r[a] = t[a]);
		var a = arguments.length - 2;
		if (a === 1) r.children = n;
		else if (1 < a) {
			for (var o = Array(a), s = 0; s < a; s++) o[s] = arguments[s + 2];
			r.children = o;
		}
		return E(e.type, i, r);
	}, e.createContext = function(e) {
		return e = {
			$$typeof: s,
			_currentValue: e,
			_currentValue2: e,
			_threadCount: 0,
			Provider: null,
			Consumer: null
		}, e.Provider = e, e.Consumer = {
			$$typeof: o,
			_context: e
		}, e;
	}, e.createElement = function(e, t, n) {
		var r, i = {}, a = null;
		if (t != null) for (r in t.key !== void 0 && (a = "" + t.key), t) T.call(t, r) && r !== "key" && r !== "__self" && r !== "__source" && (i[r] = t[r]);
		var o = arguments.length - 2;
		if (o === 1) i.children = n;
		else if (1 < o) {
			for (var s = Array(o), c = 0; c < o; c++) s[c] = arguments[c + 2];
			i.children = s;
		}
		if (e && e.defaultProps) for (r in o = e.defaultProps) i[r] === void 0 && (i[r] = o[r]);
		return E(e, a, i);
	}, e.createRef = function() {
		return { current: null };
	}, e.forwardRef = function(e) {
		return {
			$$typeof: c,
			render: e
		};
	}, e.isValidElement = ee, e.lazy = function(e) {
		return {
			$$typeof: d,
			_payload: {
				_status: -1,
				_result: e
			},
			_init: ne
		};
	}, e.memo = function(e, t) {
		return {
			$$typeof: u,
			type: e,
			compare: t === void 0 ? null : t
		};
	}, e.startTransition = re, e.unstable_useCacheRefresh = function() {
		return w.H.useCacheRefresh();
	}, e.use = function(e) {
		return w.H.use(e);
	}, e.useActionState = function(e, t, n) {
		return w.H.useActionState(e, t, n);
	}, e.useCallback = function(e, t) {
		return w.H.useCallback(e, t);
	}, e.useContext = function(e) {
		return w.H.useContext(e);
	}, e.useDebugValue = function() {}, e.useDeferredValue = function(e, t) {
		return w.H.useDeferredValue(e, t);
	}, e.useEffect = function(e, t) {
		return w.H.useEffect(e, t);
	}, e.useEffectEvent = function(e) {
		return w.H.useEffectEvent(e);
	}, e.useId = function() {
		return w.H.useId();
	}, e.useImperativeHandle = function(e, t, n) {
		return w.H.useImperativeHandle(e, t, n);
	}, e.useInsertionEffect = function(e, t) {
		return w.H.useInsertionEffect(e, t);
	}, e.useLayoutEffect = function(e, t) {
		return w.H.useLayoutEffect(e, t);
	}, e.useMemo = function(e, t) {
		return w.H.useMemo(e, t);
	}, e.useOptimistic = function(e, t) {
		return w.H.useOptimistic(e, t);
	}, e.useReducer = function(e, t, n) {
		return w.H.useReducer(e, t, n);
	}, e.useRef = function(e) {
		return w.H.useRef(e);
	}, e.useState = function(e) {
		return w.H.useState(e);
	}, e.useSyncExternalStore = function(e, t, n) {
		return w.H.useSyncExternalStore(e, t, n);
	}, e.useTransition = function() {
		return w.H.useTransition();
	}, e.version = "19.3.1";
})), n = /* @__PURE__ */ e(((e, n) => {
	n.exports = t();
})), r = n();
function i(e, t) {
	if (!e.startsWith("/") || e.startsWith("//") || /[\\\u0000-\u001f\u007f?#]/u.test(e)) throw Error("Invalid console path");
	let n = e.length;
	for (; t && n > 0 && e[n - 1] === "/";) --n;
	let r = e.slice(0, n);
	return !r || r === "/" ? [] : r.slice(1).split("/").map((e) => {
		let n = decodeURIComponent(e);
		if (t && !e || n === "." || n === ".." || /[\u0000-\u001f\u007f]/u.test(n) || t && /[/\\]/u.test(n)) throw Error("Invalid console path");
		return encodeURIComponent(n);
	});
}
function a(e, t) {
	let n = t.indexOf("?"), r = n < 0 ? t : t.slice(0, n), a = n < 0 ? "" : t.slice(n);
	if (/[#\u0000-\u001f\u007f]/u.test(a)) throw Error("Invalid console query");
	let o = e ? i(e, !0) : [], s = i(r, !1), c = r === "/" && o.length ? "/" : "";
	return `/${[...o, ...s].join("/")}${c}${a}`;
}
function o(e, t) {
	let n = new URLSearchParams({ tail: String(e) });
	return t != null && n.set("driver_uid", t), n;
}
function s(e, t) {
	return a(e.basePath, `/webserver/logs/${encodeURIComponent(t.namespace ?? "")}/${encodeURIComponent(t.app_id)}?${o(1e3, t.driver_uid)}`);
}
function c(e, t) {
	let { namespace: n, app_id: r, driver_pod: i, driver_uid: o } = t, s = new URLSearchParams({
		namespace: n,
		app_id: r,
		driver_pod: i,
		driver_uid: o
	});
	return a(e.basePath, `/webserver/run?${s}`);
}
function l(e) {
	return e == null ? {} : { "X-Spark-Driver-Uid": e };
}
function u(e) {
	let t = AbortSignal.timeout(2e4);
	return e ? AbortSignal.any([e, t]) : t;
}
function d(e) {
	return e instanceof Error ? e.message : "Something went wrong. Please try again.";
}
var f = class extends Error {
	status;
	constructor(e, t) {
		super(e), this.status = t;
	}
};
async function p(e) {
	if (e.ok) return e;
	let t = `The request failed (${e.status}). Please try again.`, n = await e.text();
	try {
		let e = JSON.parse(n);
		t = (typeof e.detail == "string" ? e.detail : e.detail?.message) || e.message || e.error?.message || t;
	} catch {
		n && !n.trimStart().startsWith("<") && (t = n.slice(0, 500));
	}
	throw new f(t, e.status);
}
function m(e) {
	let t = (t) => a(e.basePath, t);
	return {
		async runsConfig(e) {
			return (await p(await fetch(t("/runs/v1/config"), {
				signal: u(e),
				cache: "no-store",
				credentials: "same-origin"
			}))).json();
		},
		async listRuns({ namespace: e, status: n, presence: r, q: i, from: a, to: o, limit: s, cursor: c, signal: l }) {
			let d = new URLSearchParams({
				namespace: e,
				limit: String(s)
			});
			return n && d.set("status", n), r && d.set("presence", r), i && d.set("q", i), a && d.set("from", a), o && d.set("to", o), c && d.set("cursor", c), (await p(await fetch(t(`/runs/v1?${d}`), {
				signal: u(l),
				cache: "no-store",
				credentials: "same-origin"
			}))).json();
		},
		async diagnoseApp(e, n) {
			return h(await p(await fetch(t(`/webserver/api/apps/${encodeURIComponent(e.namespace ?? "")}/pods/${encodeURIComponent(e.driver_pod ?? "")}/diagnostics`), {
				signal: n,
				credentials: "same-origin",
				cache: "no-store"
			})), e);
		},
		async listApps({ namespace: e, limit: n, cursor: r, signal: i }) {
			let a = new URLSearchParams({
				namespace: e,
				limit: String(n)
			});
			return r && a.set("continue_from", r), (await p(await fetch(t(`/webserver/api/apps?${a}`), {
				signal: i,
				credentials: "same-origin"
			}))).json();
		},
		async listHistory({ signal: e }) {
			return (await (await p(await fetch(t("/webserver/api/history"), {
				signal: e,
				credentials: "same-origin"
			}))).json()).items;
		},
		async killApp(e, n, r) {
			await p(await fetch(t(`/app/${encodeURIComponent(e)}/${encodeURIComponent(n)}`), {
				method: "PATCH",
				headers: l(r),
				credentials: "same-origin"
			}));
		},
		async deleteApp(e, n, r) {
			await p(await fetch(t(`/app/${encodeURIComponent(e)}/${encodeURIComponent(n)}`), {
				method: "DELETE",
				headers: l(r),
				credentials: "same-origin"
			}));
		},
		openLogs(e, n, r, i) {
			let a = new URL(t(`/webserver/ws/logs/${encodeURIComponent(e)}/${encodeURIComponent(n)}?${o(r, i)}`), window.location.origin);
			return a.protocol = a.protocol === "https:" ? "wss:" : "ws:", new WebSocket(a);
		}
	};
}
async function h(e, t) {
	let { application: n, diagnosis: r } = await e.json(), i = !t.driver_logs && t.app_id === t.driver_pod;
	if (n?.source !== "kubernetes" || t.driver_uid && n.driver_uid !== t.driver_uid || n.created_at !== t.created_at || n.app_id !== t.app_id || n.driver_logs !== t.driver_logs || n.namespace !== t.namespace || n.driver_pod !== t.driver_pod || !r?.app_id || !i && r.app_id !== t.app_id || r.namespace !== t.namespace || r.driver_pod !== t.driver_pod) throw Error("Diagnostics belong to a different driver. Refresh the application snapshot and try again.");
	return r;
}
function g(e, t) {
	let n = /* @__PURE__ */ new Map();
	for (let t of e) {
		let e = JSON.stringify([
			t.app_id,
			t.namespace,
			t.driver_pod,
			t.driver_uid
		]);
		n.set(e, {
			...t,
			rowKey: e,
			sharedId: !1
		});
	}
	let r = /* @__PURE__ */ new Map();
	for (let e of n.values()) {
		let t = r.get(e.app_id);
		t && (t.sharedId = !0, e.sharedId = !0), r.set(e.app_id, e);
	}
	for (let e of t) {
		let t = r.get(e.app_id);
		if (t) {
			t.sharedId || (t.spark_history_proxy = !0);
			continue;
		}
		let i = JSON.stringify([e.app_id]);
		n.set(i, {
			...e,
			rowKey: i,
			sharedId: !1,
			source: "history",
			namespace: null,
			driver_logs: !1,
			spark_ui_proxy: !1
		});
	}
	return [...n.values()];
}
function _(e) {
	return !e.sharedId && e.source === "kubernetes" && e.driver_logs && !!e.namespace;
}
// src/useApplicationWatch.ts
function v(e, t) {
	let n = new Map(e.map((e) => [e.app_id, e])), r = new Set(e.map((e) => e.driver_uid));
	return n.size !== e.length || r.size !== e.length || e.some((e) => !e.driver_uid || e.namespace !== t) ? null : {
		rows: n,
		apply(i) {
			let { type: a, app: o } = JSON.parse(i);
			if (o.source !== "kubernetes" || o.namespace !== t || !o.driver_uid || !o.driver_pod || !o.app_id || typeof o.status != "string" || typeof o.driver_logs != "boolean") return !1;
			let s = n.get(o.app_id);
			if (a === "ADDED") {
				if (s || r.has(o.driver_uid) || n.size >= e.length + 50) return !1;
				r.add(o.driver_uid);
			} else {
				if (s?.driver_uid !== o.driver_uid || s.driver_pod !== o.driver_pod) return !1;
				if (a === "DELETED") return r.delete(o.driver_uid), n.delete(o.app_id);
				if (a !== "MODIFIED") return !1;
			}
			return n.set(o.app_id, o), !0;
		}
	};
}
function y({ config: e, snapshot: t, enabled: n, paused: i, reload: o, invalidate: s, publish: c }) {
	let { basePath: l, namespace: u } = e, d = r.useRef(!1), f = r.useRef(0), p = r.useRef(null), [m, h] = r.useState(!document.hidden), [g, _] = r.useState(null), y = e.watchEnabled && !e.embedded && n;
	r.useEffect(() => {
		if (!y) return;
		let e = () => h(!document.hidden);
		return e(), document.addEventListener("visibilitychange", e), () => document.removeEventListener("visibilitychange", e);
	}, [y]);
	let b = r.useRef({
		paused: i,
		invalidate: s,
		publish: c
	});
	return r.useLayoutEffect(() => {
		b.current = {
			paused: i,
			invalidate: s,
			publish: c
		};
	}), r.useEffect(() => {
		g && !i && m && (_(null), g.aborted || o());
	}, [
		g,
		i,
		m,
		o
	]), r.useEffect(() => {
		if (!y || !t || t.signal.aborted || !window.EventSource || Date.now() < f.current) return;
		let { signal: e, items: n, version: r } = t;
		function i() {
			b.current.invalidate(), _(e);
		}
		if (!m || p.current === e) {
			i();
			return;
		}
		let o = v(n, u);
		if (!o) return;
		p.current = e;
		let s = new URLSearchParams({
			namespace: u,
			resource_version: r
		}), c = Date.now(), h;
		try {
			h = new EventSource(a(l, `/webserver/api/apps/watch?${s}`));
		} catch {
			f.current = Date.now() + 6e4;
			return;
		}
		d.current = !0;
		let g = !1, x;
		function S() {
			g = !0, d.current = !1, h.close(), window.clearTimeout(x), window.clearTimeout(w);
		}
		function C(t) {
			g || e.aborted || (S(), (t || Date.now() - c < 5e3) && (f.current = Date.now() + 6e4), i());
		}
		let w = window.setTimeout(() => C(!0), 7e4);
		h.onerror = () => C(!0), h.addEventListener("fallback", () => C(!0)), h.addEventListener("reset", () => C(!1));
		function T() {
			return g || e.aborted ? !0 : b.current.paused ? (S(), i(), !0) : !1;
		}
		return h.onmessage = ({ data: e }) => {
			if (!T()) {
				try {
					if (!o.apply(e)) return C(!0);
				} catch {
					return C(!0);
				}
				x ??= window.setTimeout(() => {
					x = void 0, T() || b.current.publish([...o.rows.values()]);
				}, 100);
			}
		}, S;
	}, [
		y,
		m,
		t,
		u,
		l
	]), d;
}
// node_modules/react/cjs/react-jsx-runtime.production.js
var b = /* @__PURE__ */ e(((e) => {
	var t = Symbol.for("react.transitional.element");
	function n(e, n, r) {
		var i = null;
		if (r !== void 0 && (i = "" + r), n.key !== void 0 && (i = "" + n.key), "key" in n) for (var a in r = {}, n) a !== "key" && (r[a] = n[a]);
		else r = n;
		return n = r.ref, {
			$$typeof: t,
			type: e,
			key: i,
			ref: n === void 0 ? null : n,
			props: r
		};
	}
	e.Fragment = Symbol.for("react.fragment"), e.jsx = n, e.jsxs = n;
})), x = (/* @__PURE__ */ e(((e, t) => {
	t.exports = b();
})))(), S = /* @__PURE__ */ new Set(), C, w = Date.now();
function T() {
	w = Date.now();
	for (let e of S) e();
}
function E() {
	window.clearInterval(C), document.hidden || (T(), C = window.setInterval(T, 1e3));
}
function ee(e) {
	return S.add(e), S.size === 1 && (document.addEventListener("visibilitychange", E), E()), () => {
		S.delete(e), S.size || (window.clearInterval(C), document.removeEventListener("visibilitychange", E));
	};
}
function D() {
	return r.useSyncExternalStore(ee, () => w);
}
function te(e, t) {
	let n = Math.floor((t - e) / 1e3);
	if (!Number.isFinite(n) || n < 0) return "—";
	let r = Math.floor(n / 3600), i = Math.floor(n / 60) % 60, a = n % 60;
	return `${r ? r + "h " : ""}${r || i ? i + "m " : ""}${a}s`;
}
function O({ start: e }) {
	return /* @__PURE__ */ x.jsx(x.Fragment, { children: te(e, D()) });
}
function k({ app: e }) {
	let t = Date.parse(e.started_at ?? "");
	return Number.isFinite(t) ? e.finished_at ? /* @__PURE__ */ x.jsx(x.Fragment, { children: te(t, Date.parse(e.finished_at)) }) : e.status === "Running" ? /* @__PURE__ */ x.jsx(O, { start: t }) : /* @__PURE__ */ x.jsx(x.Fragment, { children: "—" }) : /* @__PURE__ */ x.jsx(x.Fragment, { children: "—" });
}
// src/SnapshotAge.tsx
function A({ fetchedAt: e, label: t }) {
	let n = D();
	if (!e) return /* @__PURE__ */ x.jsxs("span", { children: [t, ": no successful fetch yet."] });
	let r = Math.max(0, Math.floor((n - e.getTime()) / 1e3));
	return /* @__PURE__ */ x.jsxs("span", { children: [
		t,
		" fetched",
		" ",
		/* @__PURE__ */ x.jsxs("time", {
			dateTime: e.toISOString(),
			title: e.toLocaleString(),
			"aria-label": `${e.toLocaleString()} (${r}s ago)`,
			children: [r, "s ago"]
		}),
		"."
	] });
}
// src/icons.tsx
var ne = {
	grid: "M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z",
	search: "M21 21l-5-5 M18 10a8 8 0 1 1-16 0 8 8 0 0 1 16 0",
	refresh: "M20 7v5h-5 M4 17v-5h5 M5.5 7a7 7 0 0 1 11.6-2L20 8 M4 16l2.9 3A7 7 0 0 0 18.5 17",
	arrow: "M5 12h14 M14 7l5 5-5 5",
	back: "M19 12H5 M10 7l-5 5 5 5",
	logs: "M5 3h14v18H5z M8 7h8 M8 11h8 M8 15h5",
	external: "M14 3h7v7 M21 3l-11 11 M11 3H4a1 1 0 0 0-1 1v16a1 1 0 0 0 1 1h16a1 1 0 0 0 1-1v-7",
	close: "M6 6l12 12 M18 6L6 18",
	download: "M12 3v12 M7 10l5 5 5-5 M4 16v5h16v-5",
	copy: "M8 8h13v13H8z M16 8V3H3v13h5",
	pause: "M8 5v14 M16 5v14",
	play: "M7 4l14 8-14 8z",
	check: "M5 12l4 4L19 6",
	alert: "M12 3L2 21h20L12 3z M12 9v5 M12 17h.01",
	trash: "M3 6h18 M9 6V3h6v3 M5 6l1 15h12l1-15 M10 10v7 M14 10v7",
	stop: "M6 6h12v12H6z",
	clock: "M12 8v4l3 2 M22 12a10 10 0 1 1-20 0 10 10 0 0 1 20 0",
	layers: "M12 3L2 8l10 5 10-5-10-5z M2 12l10 5 10-5 M2 16l10 5 10-5",
	terminal: "M4 5h16v14H4z M7 9l3 3-3 3 M13 15h4"
};
function j({ name: e, className: t, style: n }) {
	return /* @__PURE__ */ x.jsx("svg", {
		"aria-hidden": "true",
		className: t,
		style: n,
		width: "18",
		height: "18",
		viewBox: "0 0 24 24",
		fill: "none",
		stroke: "currentColor",
		strokeWidth: "1.7",
		strokeLinecap: "round",
		strokeLinejoin: "round",
		children: /* @__PURE__ */ x.jsx("path", { d: ne[e] })
	});
}
function re() {
	return /* @__PURE__ */ x.jsx("svg", {
		"aria-hidden": "true",
		width: "30",
		height: "32",
		viewBox: "0 0 30 32",
		fill: "none",
		children: /* @__PURE__ */ x.jsx("path", {
			d: "m17 1-3 11H3l9 7-4 12 19-17H16l5-13h-4Z",
			fill: "currentColor"
		})
	});
}
// src/Dialog.tsx
function ie({ title: e, onClose: t, children: n, className: i = "" }) {
	let a = r.useRef(null), o = r.useId();
	return r.useEffect(() => {
		let e = a.current, t = document.activeElement;
		return e?.showModal(), () => {
			e?.close(), t instanceof HTMLElement && t.isConnected && t.focus();
		};
	}, []), /* @__PURE__ */ x.jsxs("dialog", {
		ref: a,
		className: `console-dialog ${i}`,
		"aria-labelledby": o,
		onCancel: (e) => {
			e.preventDefault(), t();
		},
		onClose: () => {
			t(), window.setTimeout(() => {
				a.current && !a.current.open && a.current.showModal();
			});
		},
		children: [/* @__PURE__ */ x.jsxs("div", {
			className: "dialog-heading",
			children: [/* @__PURE__ */ x.jsx("h2", {
				id: o,
				children: e
			}), /* @__PURE__ */ x.jsx("button", {
				className: "icon-button",
				type: "button",
				"aria-label": "Close dialog",
				onClick: t,
				children: /* @__PURE__ */ x.jsx(j, { name: "close" })
			})]
		}), n]
	});
}
// src/LogExcerpt.tsx
var M = 1e3, N = 1e5;
function ae(e, t) {
	let n = URL.createObjectURL(new Blob([e], { type: "text/plain;charset=utf-8" })), r = document.createElement("a");
	r.href = n, r.download = t, r.click(), setTimeout(() => URL.revokeObjectURL(n), 0);
}
function oe({ text: e, onClose: t }) {
	let n = e.split("\n").slice(0, M).join("\n").slice(0, N), [i, a] = r.useState(n), [o, s] = r.useState(""), [c, l] = r.useState("");
	function u(e) {
		a(e.split("\n").slice(0, M).join("\n").slice(0, N)), l("");
	}
	async function d() {
		try {
			await navigator.clipboard.writeText(i), l("Prepared excerpt copied.");
		} catch {
			l("Copy unavailable. Download the prepared excerpt instead.");
		}
	}
	return /* @__PURE__ */ x.jsxs(ie, {
		title: "Prepare log excerpt",
		onClose: t,
		children: [
			/* @__PURE__ */ x.jsx("p", { children: "This frozen preview starts with the visible lines, including your search. Edit it to remove lines before sharing. Processing stays in this browser." }),
			/* @__PURE__ */ x.jsxs("p", {
				className: "muted",
				children: [
					"Limited to the first 1,000 lines and 100,000 characters.",
					n !== e && " The visible selection was truncated.",
					" Masking is assistance only; review the entire preview for sensitive information."
				]
			}),
			/* @__PURE__ */ x.jsxs("label", {
				className: "excerpt-label",
				children: ["Excerpt preview", /* @__PURE__ */ x.jsx("textarea", {
					"aria-label": "Excerpt preview",
					rows: 12,
					maxLength: N,
					value: i,
					onChange: (e) => u(e.target.value)
				})]
			}),
			/* @__PURE__ */ x.jsxs("label", {
				className: "excerpt-label",
				children: ["Exact value to mask", /* @__PURE__ */ x.jsx("input", {
					value: o,
					onChange: (e) => s(e.target.value),
					autoComplete: "off"
				})]
			}),
			/* @__PURE__ */ x.jsxs("div", {
				className: "dialog-actions",
				children: [/* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					disabled: !o,
					onClick: () => {
						u(i.split(o).join("[MASKED]")), s("");
					},
					children: "Mask exact value"
				}), /* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					onClick: () => u(i.replace(/(\b(?:password|token|secret|api[_-]?key)\s*[=:]\s*)([^\s,;]+)/gi, "$1[MASKED]").replace(/(\bBearer\s+)[A-Za-z0-9._~+\/-]+/gi, "$1[MASKED]")),
					children: "Mask common credentials"
				})]
			}),
			c && /* @__PURE__ */ x.jsx("p", {
				role: "status",
				children: c
			}),
			/* @__PURE__ */ x.jsxs("div", {
				className: "dialog-actions",
				children: [/* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					disabled: !i,
					onClick: () => void d(),
					children: "Copy prepared excerpt"
				}), /* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					disabled: !i,
					onClick: () => ae(i, "spark-log-excerpt.txt"),
					children: "Download prepared excerpt"
				})]
			})
		]
	});
}
// src/diagnosticReport.ts
var se = /* @__PURE__ */ new Set([
	"cause_unknown",
	"collection_incomplete",
	"container_failed",
	"crash_loop",
	"deadline_exceeded",
	"image_pull_failed",
	"insufficient_resources",
	"oom_killed",
	"permission_denied",
	"pvc_missing",
	"taint_mismatch",
	"unschedulable"
]), ce = /* @__PURE__ */ new Set([
	"info",
	"warning",
	"error"
]);
function le(e) {
	return Number.isSafeInteger(e) && e >= 0 ? e : null;
}
function ue(e) {
	let t = /* @__PURE__ */ new Map();
	for (let n of e.findings) {
		let e = se.has(n.code) ? n.code : "unknown", r = ce.has(n.severity) ? n.severity : "unknown", i = `${e}/${r}`, a = t.get(i);
		a ? a.count++ : t.set(i, {
			code: e,
			severity: r,
			count: 1
		});
	}
	return JSON.stringify({
		incomplete: e.incomplete !== !1,
		inspected_pods: le(e.inspected_pods),
		inspected_events: le(e.inspected_events),
		findings: Array.from(t.values())
	}, null, 2);
}
// src/Diagnostics.tsx
var de = 25, fe = {
	severity: "",
	start: 0
}, pe = {
	error: "Errors",
	warning: "Warnings",
	info: "Info"
};
function P({ app: e, transport: t }) {
	let [n, i] = r.useState(null), [{ severity: a, start: o }, s] = r.useState(fe), c = r.useRef(null), [l, u] = r.useState(null), [f, p] = r.useState(null), [m, h] = r.useState(0), [g, _] = r.useState(null), [v, y] = r.useState(!1), b = r.useRef(""), S = e.source === "kubernetes" && !!e.driver_pod && !!e.namespace && !!t.diagnoseApp;
	r.useLayoutEffect(() => {
		u(null);
		let n = `${e.namespace}/${e.app_id}/${e.driver_pod}/${e.driver_uid}/${e.created_at}/${e.driver_logs}/${e.source}`;
		if (b.current !== n && (i(null), _(null), b.current = n), p(null), y(S), !S) return;
		let r = new AbortController(), a = window.setTimeout(() => {
			r.abort(), y(!1), p("Diagnostics timed out after 20 seconds. Retry to check the latest pod states and events.");
		}, 2e4);
		return t.diagnoseApp(e, r.signal).then((e) => {
			window.clearTimeout(a), r.signal.aborted || (i(e), s(fe), _(/* @__PURE__ */ new Date()), y(!1));
		}, (e) => {
			window.clearTimeout(a), r.signal.aborted || (p(d(e)), y(!1));
		}), () => {
			window.clearTimeout(a), r.abort();
		};
	}, [
		e.app_id,
		e.created_at,
		e.driver_logs,
		e.driver_pod,
		e.driver_uid,
		e.namespace,
		e.source,
		S,
		t,
		m
	]);
	let C = r.useMemo(() => {
		let e = /* @__PURE__ */ new Map();
		if (n && n.findings.length > de) for (let t of n.findings) {
			if (!Object.hasOwn(pe, t.severity)) continue;
			let n = e.get(t.severity);
			n ? n.push(t) : e.set(t.severity, [t]);
		}
		return e;
	}, [n]);
	if (!S) return null;
	let w = n?.findings ?? [], T = C.get(a) ?? w, E = w.length > de, ee = Math.min(o + de, T.length);
	function D(e, t = a) {
		s({
			start: e,
			severity: t
		}), c.current?.scrollIntoView({ block: "start" });
	}
	return /* @__PURE__ */ x.jsxs("section", {
		className: "diagnostics",
		"aria-label": "Application diagnostics",
		children: [
			/* @__PURE__ */ x.jsx("h3", { children: "Diagnostics" }),
			/* @__PURE__ */ x.jsx("p", {
				className: "muted",
				children: /* @__PURE__ */ x.jsx(A, {
					fetchedAt: g,
					label: "Diagnostic snapshot"
				})
			}),
			n && /* @__PURE__ */ x.jsxs("div", {
				className: "app-links",
				children: [/* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					"aria-disabled": v,
					onClick: () => {
						v || h((e) => e + 1);
					},
					children: "Refresh diagnostics"
				}), /* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					disabled: v,
					"aria-expanded": l !== null,
					onClick: () => u(l ? null : ue(n)),
					children: l ? "Hide preview" : "Preview redacted report"
				})]
			}),
			!n && !f && /* @__PURE__ */ x.jsx("p", {
				role: "status",
				children: "Checking pod states and events…"
			}),
			f && /* @__PURE__ */ x.jsxs("div", {
				className: "notice notice-error",
				role: "alert",
				children: [
					/* @__PURE__ */ x.jsx("p", { children: f }),
					n && /* @__PURE__ */ x.jsx("p", { children: "Previous diagnostic snapshot is still shown." }),
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						onClick: () => h((e) => e + 1),
						children: "Retry diagnostics"
					})
				]
			}),
			n && /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
				/* @__PURE__ */ x.jsxs("p", {
					className: "muted",
					children: [
						n.inspected_pods,
						" pods · ",
						n.inspected_events,
						" events inspected"
					]
				}),
				n.incomplete && /* @__PURE__ */ x.jsx("p", {
					className: "notice",
					role: "status",
					children: "Some evidence was unavailable or exceeded collection limits."
				}),
				l && /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
					/* @__PURE__ */ x.jsxs("label", {
						className: "excerpt-label",
						children: ["Redacted diagnostic JSON", /* @__PURE__ */ x.jsx("textarea", {
							rows: 10,
							value: l,
							readOnly: !0
						})]
					}),
					/* @__PURE__ */ x.jsxs("p", {
						className: "muted",
						children: ["Review before sharing. This file includes only counts, collection completeness, finding codes and severities. Names, identifiers and event text stay out of the file.", E && " Counts include all findings across pages and filters."]
					}),
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						onClick: () => ae(l, "spark-diagnostics-redacted.json"),
						children: "Download redacted report"
					})
				] }),
				n.findings.length === 0 && /* @__PURE__ */ x.jsx("p", { children: "No specific problems observed in this snapshot." }),
				/* @__PURE__ */ x.jsxs("div", {
					ref: c,
					children: [E && /* @__PURE__ */ x.jsxs("div", {
						className: "diagnostic-controls",
						children: [
							/* @__PURE__ */ x.jsxs("select", {
								"aria-label": "Filter findings by severity",
								value: a,
								onChange: (e) => D(0, e.target.value),
								children: [/* @__PURE__ */ x.jsxs("option", {
									value: "",
									children: [
										"All severities (",
										w.length,
										")"
									]
								}), Object.entries(pe).map(([e, t]) => {
									let n = C.get(e)?.length;
									return n ? /* @__PURE__ */ x.jsxs("option", {
										value: e,
										children: [
											t,
											" (",
											n,
											")"
										]
									}, e) : null;
								})]
							}),
							/* @__PURE__ */ x.jsx("span", {
								className: "muted",
								role: "status",
								children: T.length === 1 ? "1 finding" : `${o + 1}–${ee} of ${T.length} findings`
							}),
							T.length > de && /* @__PURE__ */ x.jsxs("div", {
								className: "app-links",
								children: [/* @__PURE__ */ x.jsx("button", {
									className: "button button-secondary button-small",
									disabled: o === 0,
									onClick: () => D(o - de),
									children: "Previous findings"
								}), /* @__PURE__ */ x.jsx("button", {
									className: "button button-secondary button-small",
									disabled: ee === T.length,
									onClick: () => D(ee),
									children: "Next findings"
								})]
							})
						]
					}), T.slice(o, ee).map((e, t) => /* @__PURE__ */ x.jsxs("article", {
						className: "diagnostic-finding",
						children: [
							/* @__PURE__ */ x.jsx("h4", { children: e.summary }),
							/* @__PURE__ */ x.jsxs("p", {
								className: "muted",
								children: [
									e.severity,
									" · ",
									e.resource,
									e.container && ` / ${e.container}`
								]
							}),
							/* @__PURE__ */ x.jsx("p", { children: e.evidence }),
							/* @__PURE__ */ x.jsxs("p", { children: [
								/* @__PURE__ */ x.jsx("strong", { children: "Next step:" }),
								" ",
								e.remediation
							] })
						]
					}, `${e.code}-${e.resource}-${e.container ?? ""}-${t}`))]
				})
			] })
		]
	});
}
// src/Applications.tsx
var F = 50, me = [
	"Running",
	"Pending",
	"Succeeded",
	"Failed",
	"Unknown"
], he = ["Succeeded", "Failed"], ge = new Intl.Collator(void 0, {
	numeric: !0,
	sensitivity: "base"
});
function _e(e, t) {
	if (t === "default") return e;
	if (t === "name-asc" || t === "name-desc") {
		let n = t === "name-asc" ? 1 : -1;
		return [...e].sort((e, t) => !e.name || !t.name ? Number(!e.name) - Number(!t.name) : n * ge.compare(e.name, t.name));
	}
	let n = t === "newest" ? -1 : 1;
	return e.map((e) => ({
		app: e,
		time: Date.parse(e.created_at ?? "")
	})).sort((e, t) => Number.isNaN(e.time) || Number.isNaN(t.time) ? Number(Number.isNaN(e.time)) - Number(Number.isNaN(t.time)) : n * (e.time - t.time)).map(({ app: e }) => e);
}
function ve({ status: e }) {
	let t = me.includes(e) ? e.toLowerCase() : "unknown";
	return /* @__PURE__ */ x.jsxs("span", {
		className: `status-badge status-${t}`,
		children: [/* @__PURE__ */ x.jsx("span", { className: "status-dot" }), e || "Unknown"]
	});
}
function I(e) {
	if (!e) return "—";
	let t = new Date(e);
	return Number.isNaN(t.getTime()) ? "—" : t.toLocaleString(void 0, {
		month: "short",
		day: "numeric",
		hour: "2-digit",
		minute: "2-digit"
	});
}
function ye({ app: e, config: t, transport: n, onOpenLogs: r }) {
	if (e.sharedId) return null;
	let i = n.sparkUiUrl ? n.sparkUiUrl(e) : function(e, t) {
		return a(e.basePath, `/webserver/ui/${encodeURIComponent(t.namespace ?? "")}/${encodeURIComponent(t.app_id)}`);
	}(t, e), o = n.historyUrl ? n.historyUrl(e) : function(e, t) {
		return a(e.basePath, `/webserver/ui-history/history/${encodeURIComponent(t.app_id)}`);
	}(t, e), c = `${e.name || e.app_id} (${e.app_id})`;
	return /* @__PURE__ */ x.jsxs("div", {
		className: "app-links",
		children: [
			e.driver_logs && e.namespace && (t.embedded ? /* @__PURE__ */ x.jsxs("button", {
				className: "text-link",
				"aria-label": `Logs for ${c}`,
				"data-app-logs": e.app_id,
				onClick: () => r(e),
				children: [/* @__PURE__ */ x.jsx(j, { name: "logs" }), "Logs"]
			}) : /* @__PURE__ */ x.jsxs("a", {
				className: "text-link",
				"aria-label": `Logs for ${c}`,
				href: s(t, e),
				children: [/* @__PURE__ */ x.jsx(j, { name: "logs" }), "Logs"]
			})),
			e.spark_ui_proxy && e.namespace && e.status === "Running" && i && /* @__PURE__ */ x.jsxs("a", {
				className: "text-link",
				"aria-label": `Spark UI for ${c}`,
				href: i,
				target: "_blank",
				rel: "noopener noreferrer",
				children: ["Spark UI", /* @__PURE__ */ x.jsx(j, { name: "external" })]
			}),
			e.spark_history_proxy && o && /* @__PURE__ */ x.jsxs("a", {
				className: "text-link",
				"aria-label": `History for ${c}`,
				href: o,
				target: "_blank",
				rel: "noopener noreferrer",
				children: ["History", /* @__PURE__ */ x.jsx(j, { name: "external" })]
			}),
			!e.driver_logs && !e.spark_ui_proxy && !e.spark_history_proxy && /* @__PURE__ */ x.jsx("span", {
				className: "muted",
				children: "No links available"
			})
		]
	});
}
function be({ Resources: e, restoreLogsFor: t, onFocusRestored: n, config: i, transport: a, namespaceEditable: o, onOpenLogs: s, onNamespaceChange: l }) {
	let u = r.useRef(null), p = i.namespace, [m, h] = r.useState(i.namespace), [v, b] = r.useState([]), [S, C] = r.useState([]), [w, T] = r.useState(null), [E, ee] = r.useState(!0), [D, te] = r.useState(!1), [O, ne] = r.useState(null), [re, M] = r.useState(!1), [N, ae] = r.useState(!1), [oe, se] = r.useState(i.historyEnabled), [ce, le] = r.useState(null), ue = ce?.cursor ? null : ce?.message, [de, fe] = r.useState(null), [pe, ge] = r.useState(""), [be, Se] = r.useState("all"), [Ce, we] = r.useState("default"), [Te, Ee] = r.useState(Math.max(0, i.refreshInterval)), [et, tt] = r.useState(null), [nt, rt] = r.useState(null), [it, at] = r.useState(null), [L, ot] = r.useState(null), [st, ct] = r.useState(!1), [lt, ut] = r.useState(null), [dt, ft] = r.useState(null), pt = r.useRef(null), mt = r.useRef(null), ht = r.useRef(0), gt = r.useRef(!1), _t = r.useRef(!1), vt = r.useCallback(async (e) => {
		let t = !!e;
		pt.current?.abort(), ne(null);
		let n = new AbortController();
		pt.current = n, gt.current = !0, t || M(!1), t ? ae(!0) : te(!0), le(null);
		try {
			let r = [], i = e, o = t ? F : Math.max(F, ht.current), s = /* @__PURE__ */ new Set(), c = null, l = null;
			do {
				let e = await a.listApps({
					namespace: p,
					limit: F,
					cursor: i,
					signal: n.signal
				});
				if (i ? l !== e.resource_version && (l = null) : l = e.resource_version ?? null, r.push(...e.items), c = e.next_cursor, t || !c || r.length >= o) break;
				if (s.has(c)) throw Error("The server returned a repeated page. Please refresh and try again.");
				s.add(c), i = c;
			} while (!n.signal.aborted);
			if (n.signal.aborted) return;
			t || M(!0), !t && !c && l && ne({
				items: r,
				version: l,
				signal: n.signal
			}), b((e) => {
				let n = t ? [...e, ...r] : r;
				return ht.current = n.length, n;
			}), T(c), tt(/* @__PURE__ */ new Date());
		} catch (t) {
			if (!n.signal.aborted) {
				let n = t instanceof f && [400, 410].includes(t.status);
				n && T(null), le({
					message: d(t),
					cursor: n ? void 0 : e
				});
			}
		} finally {
			pt.current === n && !n.signal.aborted && (gt.current = !1, ee(!1), te(!1), ae(!1));
		}
	}, [p, a]), yt = r.useCallback(async () => {
		if (mt.current?.abort(), !i.historyEnabled) {
			C([]), se(!1);
			return;
		}
		let e = new AbortController();
		mt.current = e, _t.current = !0, se(!0), fe(null);
		try {
			let t = await a.listHistory({ signal: e.signal });
			e.signal.aborted || (C(t), rt(/* @__PURE__ */ new Date()));
		} catch (t) {
			e.signal.aborted || fe(d(t));
		} finally {
			mt.current === e && (_t.current = !1), e.signal.aborted || se(!1);
		}
	}, [i.historyEnabled, a]);
	r.useEffect(() => {
		h(i.namespace);
	}, [i.namespace]), r.useEffect(() => (ht.current = 0, b([]), T(null), at(null), tt(null), ee(!0), vt(), () => pt.current?.abort()), [vt]), r.useEffect(() => (yt(), () => mt.current?.abort()), [yt]);
	let bt = !!i.stopRefreshWhenFinished && v.length > 0 && v.every((e) => he.includes(e.status)), xt = y({
		config: i,
		snapshot: O,
		enabled: Te > 0 && !bt,
		paused: !!(it || L),
		reload: vt,
		invalidate() {
			ne(null), M(!1), (it || L) && le({ message: "The live snapshot is out of date." });
		},
		publish(e) {
			ht.current = e.length, b(e), tt(/* @__PURE__ */ new Date());
		}
	});
	r.useEffect(() => {
		if (!Te || it || L || bt) return;
		let e = window.setInterval(() => {
			!document.hidden && !gt.current && (xt.current || vt(), _t.current || yt());
		}, Te * 1e3);
		return () => window.clearInterval(e);
	}, [
		Te,
		vt,
		yt,
		it,
		L,
		bt,
		xt
	]), r.useEffect(() => {
		if (!t || E) return;
		let e = Array.from(u.current?.querySelectorAll("[data-app-logs]") ?? []).find((e) => e.dataset.appLogs === t);
		e ? e.focus() : (u.current?.querySelector("h1")?.focus(), ft("The previous application's Logs control is unavailable. Applications are shown.")), n?.();
	}, [
		t,
		E,
		n
	]);
	let St = r.useMemo(() => g(v, S), [v, S]), Ct = r.useMemo(() => _e(St, Ce), [St, Ce]), wt = r.useMemo(() => {
		let e = pe.trim().toLowerCase();
		return Ct.filter((t) => (be === "all" || t.status === be) && (!e || [
			t.app_id,
			t.name,
			t.driver_pod,
			t.image
		].some((t) => t?.toLowerCase().includes(e))));
	}, [
		Ct,
		pe,
		be
	]), R = St.find((e) => e.rowKey === it);
	r.useEffect(() => {
		R || !it || E || D || oe || (at(null), u.current?.querySelector("h1")?.focus(), ft("The selected application is no longer listed. Its details were closed."));
	}, [
		it,
		R,
		E,
		D,
		oe
	]);
	let Tt = r.useMemo(() => {
		let e = /* @__PURE__ */ new Map();
		for (let { status: t } of St) e.set(t, (e.get(t) ?? 0) + 1);
		return e;
	}, [St]), Et = [.../* @__PURE__ */ new Set([
		0,
		5,
		10,
		30,
		60,
		Te
	])].sort((e, t) => e - t), en = L && R && _(R) && R.app_id === L.app.app_id && R.namespace === L.app.namespace && R.namespace === p && R.driver_uid === L.app.driver_uid && R.driver_pod === L.app.driver_pod && R.created_at === L.app.created_at && (L.action === "kill" ? i.allowKill && R.status === "Running" : i.allowDelete), tn = en && re && !D && !N;
	async function nn() {
		if (L?.app.namespace && tn && !st) {
			ct(!0), ut(null);
			try {
				let { app: e, action: t } = L;
				t === "kill" ? await a.killApp(e.namespace, e.app_id, e.driver_uid) : await a.deleteApp(e.namespace, e.app_id, e.driver_uid), ft(t === "kill" ? `Stop requested for ${e.name || e.app_id}.` : `Deletion requested for ${e.name || e.app_id}.`), ot(null), t === "delete" && at(null), vt();
			} catch (e) {
				e instanceof f && [404, 409].includes(e.status) ? (M(!1), le({ message: d(e) })) : ut(d(e));
			} finally {
				ct(!1);
			}
		}
	}
	function rn(e, t) {
		ut(null), ot({
			app: e,
			action: t,
			fetchedAt: e.source === "history" ? nt : et
		});
	}
	return /* @__PURE__ */ x.jsxs("div", {
		ref: u,
		children: [
			/* @__PURE__ */ x.jsxs("header", {
				className: "page-heading",
				children: [/* @__PURE__ */ x.jsxs("div", { children: [
					/* @__PURE__ */ x.jsx("div", {
						className: "eyebrow",
						children: i.contextLabel || "SPARK ON KUBERNETES"
					}),
					/* @__PURE__ */ x.jsxs("h1", {
						tabIndex: -1,
						children: ["Applications", /* @__PURE__ */ x.jsx("span", {
							className: "heading-dot",
							children: "."
						})]
					}),
					/* @__PURE__ */ x.jsx("p", {
						className: "page-description",
						children: "Inspect application status, open Spark UIs, and manage driver logs."
					})
				] }), /* @__PURE__ */ x.jsxs("button", {
					type: "button",
					className: "button button-secondary refresh-button",
					disabled: D || N,
					onClick: () => {
						vt(), yt();
					},
					children: [/* @__PURE__ */ x.jsx(j, {
						name: "refresh",
						className: D ? "spinning" : ""
					}), D && !E ? "Refreshing…" : "Refresh"]
				})]
			}),
			/* @__PURE__ */ x.jsxs("div", {
				className: "scope-bar",
				children: [o && i.namespaces?.length ? /* @__PURE__ */ x.jsxs("div", {
					className: "namespace-form",
					children: [/* @__PURE__ */ x.jsxs("label", {
						htmlFor: "console-namespace",
						children: [/* @__PURE__ */ x.jsx(j, { name: "layers" }), "Namespace"]
					}), /* @__PURE__ */ x.jsx("select", {
						id: "console-namespace",
						value: p,
						onChange: (e) => l(e.target.value),
						children: i.namespaces.map((e) => /* @__PURE__ */ x.jsx("option", {
							value: e,
							children: e
						}, e))
					})]
				}) : o ? /* @__PURE__ */ x.jsxs("form", {
					className: "namespace-form",
					onSubmit: (e) => {
						e.preventDefault(), m.trim() && l(m.trim());
					},
					children: [
						/* @__PURE__ */ x.jsxs("label", {
							htmlFor: "console-namespace",
							children: [/* @__PURE__ */ x.jsx(j, { name: "layers" }), "Namespace"]
						}),
						/* @__PURE__ */ x.jsx("input", {
							id: "console-namespace",
							value: m,
							onChange: (e) => h(e.target.value),
							required: !0,
							maxLength: 63,
							pattern: "[a-z0-9](([a-z0-9]|-)*[a-z0-9])?",
							title: "Use lowercase letters, numbers, and hyphens; start and end with a letter or number.",
							autoComplete: "off",
							spellCheck: !1
						}),
						/* @__PURE__ */ x.jsxs("button", {
							className: "button button-small button-secondary",
							type: "submit",
							disabled: !m.trim() || m.trim() === p,
							children: ["Apply", /* @__PURE__ */ x.jsx(j, { name: "arrow" })]
						})
					]
				}) : /* @__PURE__ */ x.jsxs("span", {
					className: "namespace-label",
					children: [
						/* @__PURE__ */ x.jsx(j, { name: "layers" }),
						"Namespace ",
						/* @__PURE__ */ x.jsx("strong", { children: p })
					]
				}), /* @__PURE__ */ x.jsx("div", {
					className: "refresh-settings",
					children: bt ? /* @__PURE__ */ x.jsx("span", { children: "Auto-refresh ended" }) : /* @__PURE__ */ x.jsxs(x.Fragment, { children: [/* @__PURE__ */ x.jsx("label", {
						htmlFor: "console-refresh",
						children: "Auto-refresh"
					}), /* @__PURE__ */ x.jsx("select", {
						id: "console-refresh",
						value: Te,
						onChange: (e) => Ee(Number(e.target.value)),
						children: Et.map((e) => /* @__PURE__ */ x.jsx("option", {
							value: e,
							children: e ? `Every ${e}s` : "Off"
						}, e))
					})] })
				})]
			}),
			/* @__PURE__ */ x.jsx("section", {
				className: "stats-grid",
				"aria-label": "Loaded application counts",
				children: [
					["all", `Across loaded pages${i.historyEnabled ? " and history" : ""}`],
					["Running", "Currently processing"],
					["Pending", "Waiting to start"],
					["Failed", "May need your attention"]
				].map(([e, t]) => /* @__PURE__ */ x.jsxs("button", {
					className: "stat-card",
					"aria-pressed": be === e,
					title: e === "all" || be === e ? "Show all statuses" : `Filter by status: ${e}`,
					onClick: () => Se(be === e ? "all" : e),
					children: [
						/* @__PURE__ */ x.jsxs("span", {
							className: "stat-label",
							children: [e === "all" ? "Loaded applications" : e, e === "all" ? /* @__PURE__ */ x.jsx(j, { name: "layers" }) : /* @__PURE__ */ x.jsx("span", { className: `stat-marker marker-${e.toLowerCase()}` })]
						}),
						/* @__PURE__ */ x.jsx("strong", { children: E ? "—" : e === "all" ? St.length : Tt.get(e) ?? 0 }),
						/* @__PURE__ */ x.jsx("span", {
							className: "stat-note",
							children: t
						})
					]
				}, e))
			}),
			bt && /* @__PURE__ */ x.jsxs("div", {
				className: "notice notice-info",
				role: "status",
				children: [/* @__PURE__ */ x.jsx(j, { name: "clock" }), /* @__PURE__ */ x.jsxs("span", { children: [/* @__PURE__ */ x.jsx("strong", { children: "Live refresh ended." }), " The application has finished, so this view no longer updates automatically. Use Refresh to check its latest state."] })]
			}),
			dt && /* @__PURE__ */ x.jsxs("div", {
				className: "notice notice-success",
				role: "status",
				children: [
					/* @__PURE__ */ x.jsx(j, { name: "check" }),
					/* @__PURE__ */ x.jsx("span", { children: dt }),
					/* @__PURE__ */ x.jsx("button", {
						className: "icon-button",
						"aria-label": "Dismiss notification",
						onClick: () => ft(null),
						children: /* @__PURE__ */ x.jsx(j, { name: "close" })
					})
				]
			}),
			ce && /* @__PURE__ */ x.jsxs("div", {
				className: "notice notice-error",
				role: "alert",
				children: [
					/* @__PURE__ */ x.jsx(j, { name: "alert" }),
					/* @__PURE__ */ x.jsxs("span", { children: [
						/* @__PURE__ */ x.jsx("strong", { children: ce.cursor ? "The next page could not be loaded." : "Applications could not be refreshed." }),
						" ",
						ce.message
					] }),
					/* @__PURE__ */ x.jsx("button", {
						className: "text-link",
						onClick: () => void vt(ce.cursor),
						children: "Try again"
					})
				]
			}),
			i.embedded && i.partialSubmission && /* @__PURE__ */ x.jsxs("div", {
				className: "notice notice-warning",
				role: "status",
				children: [/* @__PURE__ */ x.jsx(j, { name: "alert" }), /* @__PURE__ */ x.jsxs("span", { children: [/* @__PURE__ */ x.jsx("strong", { children: "Submission failed after driver creation." }), " The driver may still be running. Check the task log, driver status and application output before retrying."] })]
			}),
			de && /* @__PURE__ */ x.jsxs("div", {
				className: "notice notice-warning",
				role: "status",
				children: [
					/* @__PURE__ */ x.jsx(j, { name: "alert" }),
					/* @__PURE__ */ x.jsxs("span", { children: [
						/* @__PURE__ */ x.jsx("strong", { children: "History is unavailable." }),
						" Live applications are still shown. ",
						de
					] }),
					/* @__PURE__ */ x.jsx("button", {
						className: "text-link",
						onClick: () => void yt(),
						children: "Retry history"
					})
				]
			}),
			/* @__PURE__ */ x.jsxs("section", {
				className: "applications-card",
				"aria-label": "Applications",
				children: [
					/* @__PURE__ */ x.jsxs("div", {
						className: "table-toolbar application-controls",
						children: [/* @__PURE__ */ x.jsxs("div", {
							className: "section-title",
							children: [/* @__PURE__ */ x.jsx("h2", { children: "Workloads" }), /* @__PURE__ */ x.jsxs("span", {
								className: "count-pill",
								children: [St.length, " loaded"]
							})]
						}), /* @__PURE__ */ x.jsxs("div", {
							className: "table-filters",
							children: [
								/* @__PURE__ */ x.jsxs("label", {
									className: "search-field",
									children: [
										/* @__PURE__ */ x.jsx(j, { name: "search" }),
										/* @__PURE__ */ x.jsx("span", {
											className: "sr-only",
											children: "Search loaded applications"
										}),
										/* @__PURE__ */ x.jsx("input", {
											type: "search",
											placeholder: "Search applications…",
											value: pe,
											onChange: (e) => ge(e.target.value)
										})
									]
								}),
								/* @__PURE__ */ x.jsxs("label", {
									className: "status-select",
									children: [/* @__PURE__ */ x.jsx("span", {
										className: "sr-only",
										children: "Filter by status"
									}), /* @__PURE__ */ x.jsxs("select", {
										value: be,
										onChange: (e) => Se(e.target.value),
										children: [/* @__PURE__ */ x.jsx("option", {
											value: "all",
											children: "All statuses"
										}), me.map((e) => /* @__PURE__ */ x.jsx("option", {
											value: e,
											children: e
										}, e))]
									})]
								}),
								/* @__PURE__ */ x.jsxs("label", {
									className: "status-select",
									children: [/* @__PURE__ */ x.jsx("span", {
										className: "sr-only",
										children: "Sort loaded applications"
									}), /* @__PURE__ */ x.jsxs("select", {
										value: Ce,
										onChange: (e) => we(e.target.value),
										children: [
											/* @__PURE__ */ x.jsx("option", {
												value: "default",
												children: "Default order"
											}),
											/* @__PURE__ */ x.jsx("option", {
												value: "name-asc",
												children: "Name A–Z"
											}),
											/* @__PURE__ */ x.jsx("option", {
												value: "name-desc",
												children: "Name Z–A"
											}),
											/* @__PURE__ */ x.jsx("option", {
												value: "newest",
												children: "Newest first"
											}),
											/* @__PURE__ */ x.jsx("option", {
												value: "oldest",
												children: "Oldest first"
											})
										]
									})]
								})
							]
						})]
					}),
					E ? /* @__PURE__ */ x.jsxs("div", {
						className: "empty-state",
						role: "status",
						children: [
							/* @__PURE__ */ x.jsx("span", { className: "loading-ring" }),
							/* @__PURE__ */ x.jsx("h3", { children: "Loading applications" }),
							/* @__PURE__ */ x.jsxs("p", { children: [
								"Checking the workloads in ",
								p,
								"."
							] })
						]
					}) : wt.length === 0 ? /* @__PURE__ */ x.jsxs("div", {
						className: "empty-state",
						children: [
							/* @__PURE__ */ x.jsx("div", {
								className: "empty-icon",
								children: /* @__PURE__ */ x.jsx(j, { name: pe || be !== "all" ? "search" : "layers" })
							}),
							/* @__PURE__ */ x.jsx("h3", { children: pe || be !== "all" ? "No matching applications" : ue ? "Applications are unavailable" : "A little quiet here" }),
							/* @__PURE__ */ x.jsx("p", { children: pe || be !== "all" ? "Try a different search or status. Filters apply to loaded applications." : ue ? "Try refreshing the list when the connection is available." : `No applications have been found in ${p}${i.historyEnabled ? " or the loaded history" : ""}.` }),
							(pe || be !== "all") && /* @__PURE__ */ x.jsx("button", {
								className: "button button-secondary",
								onClick: () => {
									ge(""), Se("all");
								},
								children: "Clear filters"
							})
						]
					}) : /* @__PURE__ */ x.jsx("div", {
						className: "table-scroll",
						children: /* @__PURE__ */ x.jsxs("table", {
							className: "application-table workload-table",
							children: [
								/* @__PURE__ */ x.jsxs("caption", {
									className: "sr-only",
									children: [
										"Loaded Spark applications in ",
										p,
										"; archived applications may have no namespace."
									]
								}),
								/* @__PURE__ */ x.jsx("thead", { children: /* @__PURE__ */ x.jsxs("tr", { children: [
									/* @__PURE__ */ x.jsx("th", {
										scope: "col",
										"aria-sort": Ce === "name-asc" ? "ascending" : Ce === "name-desc" ? "descending" : void 0,
										children: "Application"
									}),
									/* @__PURE__ */ x.jsx("th", {
										scope: "col",
										children: "Status"
									}),
									/* @__PURE__ */ x.jsx("th", {
										scope: "col",
										className: "column-created",
										"aria-sort": Ce === "newest" ? "descending" : Ce === "oldest" ? "ascending" : void 0,
										children: "Created"
									}),
									/* @__PURE__ */ x.jsx("th", {
										scope: "col",
										className: "column-driver",
										children: "Driver"
									}),
									/* @__PURE__ */ x.jsx("th", {
										scope: "col",
										children: "Quick links"
									}),
									/* @__PURE__ */ x.jsx("th", {
										scope: "col",
										children: /* @__PURE__ */ x.jsx("span", {
											className: "sr-only",
											children: "Details"
										})
									})
								] }) }),
								/* @__PURE__ */ x.jsx("tbody", { children: wt.map((e) => /* @__PURE__ */ x.jsxs("tr", { children: [
									/* @__PURE__ */ x.jsxs("td", { children: [/* @__PURE__ */ x.jsx("button", {
										className: "application-name",
										onClick: () => at(e.rowKey),
										children: e.name || e.app_id
									}), /* @__PURE__ */ x.jsxs("div", {
										className: "application-meta",
										children: [
											/* @__PURE__ */ x.jsx("span", {
												className: "mono",
												title: e.app_id,
												children: e.app_id
											}),
											e.sharedId && e.driver_pod && /* @__PURE__ */ x.jsx("span", {
												className: "mono",
												title: e.driver_pod,
												children: e.driver_pod
											}),
											e.source === "history" && /* @__PURE__ */ x.jsx("span", {
												className: "archive-label",
												children: i.embedded ? "Driver removed · task reference" : "Archived · namespace unknown"
											})
										]
									})] }),
									/* @__PURE__ */ x.jsx("td", { children: /* @__PURE__ */ x.jsx(ve, { status: e.status }) }),
									/* @__PURE__ */ x.jsxs("td", {
										className: "column-created",
										children: [/* @__PURE__ */ x.jsx("time", {
											dateTime: e.created_at || void 0,
											title: e.created_at || void 0,
											children: I(e.created_at)
										}), e.started_at && (e.finished_at || e.status === "Running") && /* @__PURE__ */ x.jsxs("span", {
											className: "muted cell-secondary",
											children: [
												/* @__PURE__ */ x.jsx(k, { app: e }),
												" ",
												e.finished_at ? "runtime" : "elapsed"
											]
										})]
									}),
									/* @__PURE__ */ x.jsxs("td", {
										className: "column-driver",
										children: [/* @__PURE__ */ x.jsx("span", {
											className: "driver-label mono",
											title: e.driver_pod || void 0,
											children: e.driver_pod || "—"
										}), /* @__PURE__ */ x.jsx("span", {
											className: "muted cell-secondary",
											children: e.spark_version ? `Spark ${e.spark_version}` : e.source === "history" ? i.embedded ? "Task reference" : "History server" : "Kubernetes"
										})]
									}),
									/* @__PURE__ */ x.jsxs("td", { children: [e.sharedId && /* @__PURE__ */ x.jsx("span", {
										className: "muted",
										children: "Shared application ID"
									}), /* @__PURE__ */ x.jsx(ye, {
										app: e,
										config: i,
										transport: a,
										onOpenLogs: s
									})] }),
									/* @__PURE__ */ x.jsx("td", { children: /* @__PURE__ */ x.jsx("button", {
										className: "icon-button",
										"aria-label": `View details for ${e.name || e.app_id}`,
										onClick: () => at(e.rowKey),
										children: /* @__PURE__ */ x.jsx(j, { name: "arrow" })
									}) })
								] }, e.rowKey)) })
							]
						})
					}),
					/* @__PURE__ */ x.jsxs("div", {
						className: "table-footer",
						children: [/* @__PURE__ */ x.jsxs("span", { children: [E ? "Loading…" : `Showing ${wt.length} of ${St.length} loaded applications`, oe && !E ? " · Loading history…" : ""] }), w && /* @__PURE__ */ x.jsxs("button", {
							className: "button button-secondary button-small",
							disabled: N || D,
							onClick: () => void vt(w),
							children: [N ? "Loading…" : "Load more", /* @__PURE__ */ x.jsx(j, { name: "arrow" })]
						})]
					})
				]
			}),
			/* @__PURE__ */ x.jsxs("div", {
				className: "page-footnote",
				children: [/* @__PURE__ */ x.jsxs("span", { children: [/* @__PURE__ */ x.jsx(j, { name: "clock" }), /* @__PURE__ */ x.jsx(A, {
					fetchedAt: et,
					label: "Application list"
				})] }), /* @__PURE__ */ x.jsx("span", { children: "Counts reflect loaded applications, not the entire cluster." })]
			}),
			R && !L && /* @__PURE__ */ x.jsxs(ie, {
				title: R.name || R.app_id,
				onClose: () => at(null),
				children: [
					/* @__PURE__ */ x.jsxs("div", {
						className: "detail-summary",
						children: [/* @__PURE__ */ x.jsx(ve, { status: R.status }), /* @__PURE__ */ x.jsx("span", {
							className: "source-label",
							children: R.source === "history" ? i.embedded ? "Driver removed · task reference" : "Archived application" : "Kubernetes application"
						})]
					}),
					/* @__PURE__ */ x.jsxs("p", {
						className: "muted",
						children: [
							/* @__PURE__ */ x.jsx(A, {
								fetchedAt: R.source === "history" ? nt : et,
								label: "Application snapshot"
							}),
							" ",
							bt ? "Auto-refresh ended because the application finished." : Te > 0 ? "Auto-refresh paused while details are open." : "Auto-refresh is off."
						]
					}),
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						"aria-disabled": D || oe,
						onClick: () => {
							D || oe || (vt(), yt());
						},
						children: "Refresh application snapshot"
					}),
					(R.source === "history" ? de : ue) && /* @__PURE__ */ x.jsx("p", {
						role: "alert",
						children: "Snapshot refresh failed. Previous application data is still shown."
					}),
					R.sharedId && /* @__PURE__ */ x.jsx("p", {
						className: "notice notice-warning",
						role: "status",
						children: "Multiple drivers share this application ID. Logs, Spark UI, history, Stop and Delete need a unique ID."
					}),
					/* @__PURE__ */ x.jsx(xe, { selected: R }),
					/* @__PURE__ */ x.jsxs("div", {
						className: "detail-links",
						children: [!i.embedded && R.source === "kubernetes" && R.driver_logs && R.driver_uid && R.driver_pod && R.namespace && /* @__PURE__ */ x.jsxs("a", {
							className: "text-link",
							href: c(i, {
								namespace: R.namespace,
								app_id: R.app_id,
								driver_pod: R.driver_pod,
								driver_uid: R.driver_uid
							}),
							children: ["View this run ", /* @__PURE__ */ x.jsx(j, { name: "arrow" })]
						}), /* @__PURE__ */ x.jsx(ye, {
							app: R,
							config: i,
							transport: a,
							onOpenLogs: s
						})]
					}),
					!i.embedded && e && R.source === "kubernetes" && R.driver_uid && /* @__PURE__ */ x.jsx(e, {
						app: R,
						config: i
					}, R.driver_uid),
					/* @__PURE__ */ x.jsx(P, {
						app: R,
						transport: a
					}),
					_(R) && (i.allowKill && R.status === "Running" || i.allowDelete) && /* @__PURE__ */ x.jsxs("div", {
						className: "dialog-actions destructive-actions",
						children: [i.allowKill && R.status === "Running" && /* @__PURE__ */ x.jsxs("button", {
							className: "button button-secondary",
							onClick: () => rn(R, "kill"),
							children: [/* @__PURE__ */ x.jsx(j, { name: "stop" }), "Stop application"]
						}), i.allowDelete && /* @__PURE__ */ x.jsxs("button", {
							className: "button button-danger-outline",
							onClick: () => rn(R, "delete"),
							children: [/* @__PURE__ */ x.jsx(j, { name: "trash" }), "Delete application"]
						})]
					})
				]
			}),
			L && /* @__PURE__ */ x.jsxs(ie, {
				title: L.action === "kill" ? "Stop this application?" : "Delete this application?",
				onClose: () => {
					st || ot(null);
				},
				className: "confirmation-dialog",
				children: [
					/* @__PURE__ */ x.jsx("div", {
						className: "confirmation-icon",
						children: /* @__PURE__ */ x.jsx(j, { name: L.action === "kill" ? "stop" : "trash" })
					}),
					/* @__PURE__ */ x.jsxs("p", { children: [
						/* @__PURE__ */ x.jsx("strong", { children: L.app.name || L.app.app_id }),
						" ",
						"in ",
						/* @__PURE__ */ x.jsx("strong", { children: L.app.namespace })
					] }),
					/* @__PURE__ */ x.jsxs("p", {
						className: "mono",
						children: [
							"Application ID: ",
							L.app.app_id,
							" · Driver pod:",
							" ",
							L.app.driver_pod || "Unknown"
						]
					}),
					/* @__PURE__ */ x.jsxs("p", {
						className: "muted",
						children: [
							/* @__PURE__ */ x.jsx(A, {
								fetchedAt: L.fetchedAt,
								label: "Application snapshot"
							}),
							" ",
							"Auto-refresh paused during confirmation."
						]
					}),
					/* @__PURE__ */ x.jsx("p", {
						className: "muted",
						children: L.action === "kill" ? "This stops the running driver. The application will stop processing, and its existing resources remain available for inspection." : "This removes the driver pod and its dependent resources. This action cannot be undone."
					}),
					!st && !en && /* @__PURE__ */ x.jsx("p", {
						role: "alert",
						children: "The driver or available actions changed. Review the current application before trying again."
					}),
					!st && en && !D && !re && /* @__PURE__ */ x.jsxs("p", {
						role: "alert",
						children: [
							"Snapshot refresh failed. ",
							ue,
							" Cancel and refresh the application snapshot before trying again."
						]
					}),
					lt && /* @__PURE__ */ x.jsx("div", {
						className: "notice notice-error",
						role: "alert",
						children: lt
					}),
					/* @__PURE__ */ x.jsxs("div", {
						className: "dialog-actions",
						children: [/* @__PURE__ */ x.jsx("button", {
							className: "button button-secondary",
							disabled: st,
							onClick: () => ot(null),
							children: "Cancel"
						}), /* @__PURE__ */ x.jsx("button", {
							className: "button button-danger",
							disabled: st || !tn,
							onClick: () => void nn(),
							children: st ? "Working…" : L.action === "kill" ? "Stop application" : "Delete application"
						})]
					})
				]
			})
		]
	});
}
function xe({ selected: e }) {
	return /* @__PURE__ */ x.jsxs("dl", {
		className: "detail-grid",
		children: [[
			["Application ID", e.app_id],
			["Namespace", e.namespace || "Unknown · archived application"],
			["Created", I(e.created_at)],
			["Driver pod", e.driver_pod],
			["Image", e.image],
			["Spark version", e.spark_version],
			["Node", e.node_name],
			["Started", e.started_at && new Date(e.started_at).toLocaleString()],
			["Finished", e.finished_at && new Date(e.finished_at).toLocaleString()]
		].map(([e, t]) => /* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: e }), /* @__PURE__ */ x.jsx("dd", { children: t || "—" })] }, e)), /* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Duration" }), /* @__PURE__ */ x.jsx("dd", { children: /* @__PURE__ */ x.jsx(k, { app: e }) })] })]
	});
}
// src/Resources.tsx
var Se = new Intl.NumberFormat(void 0, { maximumSignificantDigits: 4 });
function Ce(e, t, n = 1) {
	let r = 0, i = 0;
	for (let { requests: a, attempt_hours: o } of e) {
		let e = a[t];
		e !== null && o !== null && (r += e * o / n, i++);
	}
	return {
		amount: i ? r : null,
		complete: i === e.length,
		label: i ? `${Se.format(r)} (${i}/${e.length})` : "Unavailable"
	};
}
function we(e) {
	let t = e.trim();
	return t ? t.length <= 24 && /^(?:\d+(?:\.\d*)?|\.\d+)$/.test(t) ? Number(t) : NaN : null;
}
function Te({ cpu: e, memory: t, partial: n }) {
	let [i, a] = r.useState(""), [o, s] = r.useState(""), c = we(i), l = we(o), u = c != null && e.amount != null ? c * e.amount : null, d = l != null && t.amount != null ? l * t.amount : null, f = n || !e.complete || !t.complete || u == null || d == null;
	return /* @__PURE__ */ x.jsxs("details", {
		className: "resource-cost",
		children: [
			/* @__PURE__ */ x.jsx("summary", { children: "Estimate cost" }),
			/* @__PURE__ */ x.jsx("p", { children: "Use the same currency or unit for both rates. Blank rates are excluded. Rates stay in this panel until you refresh or close it." }),
			/* @__PURE__ */ x.jsxs("div", {
				className: "resource-grid",
				children: [/* @__PURE__ */ x.jsxs("label", { children: ["Rate per CPU core-hour", /* @__PURE__ */ x.jsx("input", {
					inputMode: "decimal",
					autoComplete: "off",
					"aria-invalid": Number.isNaN(c),
					value: i,
					onChange: (e) => a(e.target.value)
				})] }), /* @__PURE__ */ x.jsxs("label", { children: ["Rate per GiB-hour", /* @__PURE__ */ x.jsx("input", {
					inputMode: "decimal",
					autoComplete: "off",
					"aria-invalid": Number.isNaN(l),
					value: o,
					onChange: (e) => s(e.target.value)
				})] })]
			}),
			Number.isNaN(c) || Number.isNaN(l) ? /* @__PURE__ */ x.jsx("p", {
				role: "alert",
				children: "Use nonnegative rates with a decimal point, up to 24 characters."
			}) : (c != null || l != null) && /* @__PURE__ */ x.jsx("output", { children: u == null && d == null ? "Cost unavailable for the selected rates." : /* @__PURE__ */ x.jsxs(x.Fragment, { children: [/* @__PURE__ */ x.jsxs("strong", { children: [
				f ? "Partial cost estimate" : "Estimated cost",
				" ·",
				" ",
				Se.format((u ?? 0) + (d ?? 0))
			] }), /* @__PURE__ */ x.jsxs("span", { children: [
				"CPU ",
				u == null ? "excluded" : Se.format(u),
				" · Memory",
				" ",
				d == null ? "excluded" : Se.format(d)
			] })] }) })
		]
	});
}
function Ee({ pods: e, incomplete: t }) {
	let n = e.flatMap((e) => e.containers), r = Ce(n, "cpu_cores"), i = Ce(n, "memory_mib", 1024), a = e.some((e) => e.reasons.some((e) => e.includes("OOMKilled"))), o = n.some(({ usage: e, limits: t }) => e?.memory_mib != null && !!t.memory_mib && e.memory_mib >= t.memory_mib * .9), s = n.some(({ usage: e, requests: t }) => e?.cpu_cores != null && !!t.cpu_cores && e.cpu_cores > t.cpu_cores), c = n.some(({ usage: e, requests: t }) => e?.cpu_cores != null && !!t.cpu_cores && e.cpu_cores < t.cpu_cores * .25);
	return /* @__PURE__ */ x.jsxs("div", {
		className: "resource-summary",
		children: [
			/* @__PURE__ */ x.jsxs("strong", { children: [
				"Estimated requests · Driver + ",
				e.length - 1,
				" ",
				e.length === 2 ? "executor" : "executors"
			] }),
			/* @__PURE__ */ x.jsxs("div", {
				className: "resource-grid",
				children: [/* @__PURE__ */ x.jsxs("div", { children: ["CPU core-hours", /* @__PURE__ */ x.jsx("strong", { children: r.label })] }), /* @__PURE__ */ x.jsxs("div", { children: ["GiB-hours", /* @__PURE__ */ x.jsx("strong", { children: i.label })] })]
			}),
			/* @__PURE__ */ x.jsx("p", {
				className: "muted",
				children: "Containers counted / inspected. Latest attempts only. Deleted pods and earlier attempts are excluded."
			}),
			/* @__PURE__ */ x.jsx(Te, {
				cpu: r,
				memory: i,
				partial: t || e.some((e) => e.restarts !== 0)
			}),
			a ? /* @__PURE__ */ x.jsx("p", { children: "Memory kill recorded. Check container limits, heap and Spark memory overhead before resizing." }) : o && /* @__PURE__ */ x.jsx("p", { children: "Memory reached 90% of a limit. Check peak usage and Spark memory overhead." }),
			s && /* @__PURE__ */ x.jsx("p", { children: "CPU exceeds a request. Check for sustained demand and throttling during busy stages." }),
			c && /* @__PURE__ */ x.jsx("p", { children: "CPU is below 25% of a request. Check task parallelism and skew across busy stages before reducing cores." }),
			/* @__PURE__ */ x.jsx("p", {
				className: "muted",
				children: "Compare several representative samples before changing requests. Missing or stale metrics appear as —."
			})
		]
	});
}
function et({ container: e, metric: t }) {
	let n = e.usage?.[t], r = e.requests[t], i = e.limits[t], a = n != null && r ? n / r * 100 : null;
	return /* @__PURE__ */ x.jsxs("div", { children: [
		/* @__PURE__ */ x.jsx("span", { children: t === "cpu_cores" ? "CPU cores" : "Memory MiB" }),
		/* @__PURE__ */ x.jsxs("strong", { children: [
			n == null ? "—" : Se.format(n),
			" /",
			" ",
			r == null ? "—" : Se.format(r)
		] }),
		/* @__PURE__ */ x.jsx("div", {
			className: "resource-track",
			"aria-hidden": "true",
			children: a !== null && /* @__PURE__ */ x.jsx("span", {
				className: a > 100 ? "over-request" : "",
				style: { width: `${Math.min(a, 100)}%` }
			})
		}),
		/* @__PURE__ */ x.jsxs("span", {
			className: "muted",
			children: [
				a == null ? "" : `${Se.format(a)}% · `,
				"Limit",
				" ",
				i == null ? "—" : Se.format(i)
			]
		})
	] });
}
function tt({ pod: e }) {
	return /* @__PURE__ */ x.jsxs("article", {
		className: "resource-pod",
		children: [
			/* @__PURE__ */ x.jsxs("h4", { children: [
				e.role === "driver" ? "Driver" : "Executor",
				" · ",
				e.name
			] }),
			/* @__PURE__ */ x.jsxs("p", { children: [
				e.phase,
				" · ",
				e.node ?? "No node assigned",
				" · Restarts",
				" ",
				e.restarts ?? "—"
			] }),
			e.reasons.map((e, t) => /* @__PURE__ */ x.jsx("p", {
				className: "resource-reason",
				children: e
			}, t)),
			/* @__PURE__ */ x.jsx("p", {
				className: "muted",
				children: e.sampled_at ? `Sample ${new Date(e.sampled_at).toLocaleString()} · ${e.window_seconds}s window` : "Usage unavailable"
			}),
			e.containers.map((e) => /* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsxs("div", {
				className: "muted",
				children: [e.name, " · Usage / request"]
			}), /* @__PURE__ */ x.jsxs("div", {
				className: "resource-grid",
				children: [/* @__PURE__ */ x.jsx(et, {
					container: e,
					metric: "cpu_cores"
				}), /* @__PURE__ */ x.jsx(et, {
					container: e,
					metric: "memory_mib"
				})]
			})] }, e.name))
		]
	});
}
function nt({ pods: e }) {
	let [t, n] = r.useState(""), i = t.trim().toLowerCase(), a = e.filter((e) => [
		e.name,
		e.role,
		e.node,
		e.phase,
		...e.reasons
	].some((e) => e?.toLowerCase().includes(i)));
	return /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
		e.length > 1 && /* @__PURE__ */ x.jsx("input", {
			type: "search",
			"aria-label": "Filter pod details",
			placeholder: "Pod, role, node, phase or reason",
			value: t,
			onChange: (e) => n(e.target.value)
		}),
		i && /* @__PURE__ */ x.jsxs("p", {
			className: "muted",
			role: "status",
			children: [
				a.length,
				" of ",
				e.length,
				" pods match. Estimates include all inspected pods."
			]
		}),
		a.map((e) => /* @__PURE__ */ x.jsx(tt, { pod: e }, e.uid))
	] });
}
function rt({ url: e, app: t }) {
	let [n, i] = r.useState(0), [a, o] = r.useState(null), [s, c] = r.useState(null), { namespace: l, driver_pod: u, driver_uid: f } = t;
	r.useEffect(() => {
		if (!n) return;
		let t = new AbortController(), r = window.setTimeout(() => {
			t.abort(), c("Resource snapshot timed out. Please try again.");
		}, 2e4);
		return async function() {
			let n = await (await p(await fetch(e, {
				signal: t.signal,
				credentials: "same-origin",
				cache: "no-store"
			}))).json(), r = n?.pods?.[0];
			if (n?.namespace !== l || r?.role !== "driver" || r.uid !== f || r.name !== u) throw Error("Driver identity changed. Refresh the application snapshot.");
			t.signal.aborted || o(n);
		}().catch((e) => {
			t.signal.aborted || c(d(e));
		}).finally(() => window.clearTimeout(r)), () => {
			window.clearTimeout(r), t.abort();
		};
	}, [
		n,
		e,
		l,
		u,
		f
	]);
	let m = !!n && !a && !s;
	function h(e) {
		o(null), c(null), i(e);
	}
	return /* @__PURE__ */ x.jsxs("section", {
		className: "resource-panel",
		"aria-label": "Resources and executors",
		children: [
			/* @__PURE__ */ x.jsxs("div", {
				className: "resource-actions",
				children: [/* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					"aria-expanded": !!n,
					onClick: () => h(+!n),
					children: n ? "Hide resources" : "Resources and executors"
				}), !!n && /* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					"aria-disabled": m,
					onClick: () => !m && h(n + 1),
					children: s ? "Retry resources" : "Refresh resources"
				})]
			}),
			m && /* @__PURE__ */ x.jsx("p", {
				role: "status",
				children: "Reading pod requests and usage…"
			}),
			s && /* @__PURE__ */ x.jsx("p", {
				className: "notice notice-error",
				role: "alert",
				children: s
			}),
			a && /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
				/* @__PURE__ */ x.jsxs("p", {
					className: "muted",
					children: ["Snapshot · ", new Date(a.observed_at).toLocaleString()]
				}),
				a.incomplete && /* @__PURE__ */ x.jsx("p", {
					className: "notice",
					role: "status",
					children: "Partial snapshot. Some executors could not be verified, read or included within the 20-pod executor limit."
				}),
				/* @__PURE__ */ x.jsx(Ee, {
					pods: a.pods,
					incomplete: a.incomplete
				}),
				/* @__PURE__ */ x.jsx(nt, { pods: a.pods })
			] })
		]
	});
}
function it({ config: e, app: t }) {
	if (e.embedded || t.source !== "kubernetes" || !t.namespace || !t.driver_pod || !t.driver_uid) return null;
	let n = new URLSearchParams({ driver_uid: t.driver_uid }), r = a(e.basePath, `/webserver/api/apps/${encodeURIComponent(t.namespace)}/pods/${encodeURIComponent(t.driver_pod)}/resources?${n}`);
	return /* @__PURE__ */ x.jsx(rt, {
		url: r,
		app: t
	}, r);
}
// src/RunReceipt.tsx
function at({ run: e }) {
	let { namespace: t, app_id: n, driver_pod: r, driver_uid: i } = e;
	return /* @__PURE__ */ x.jsxs("button", {
		className: "button button-secondary",
		onClick: function() {
			ae(JSON.stringify({
				schema_version: 1,
				run: {
					namespace: t,
					app_id: n,
					driver_pod: r,
					driver_uid: i
				}
			}, null, 2) + "\n", `${n}.json`);
		},
		children: [/* @__PURE__ */ x.jsx(j, { name: "download" }), "Download receipt"]
	});
}
// src/RunView.tsx
function L(e, t, n) {
	let [i, o] = r.useState(), [s, c] = r.useState(""), [l, u] = r.useState(!1), [d, m] = r.useState(0);
	return r.useEffect(() => {
		let r, i = 0, s = new AbortController();
		async function l() {
			u(!0);
			let l = 0;
			try {
				let r = await (await p(await fetch(a(e, `/webserver/api/apps/${encodeURIComponent(t.namespace)}/pods/${encodeURIComponent(t.driver_pod)}`), {
					cache: "no-store",
					credentials: "same-origin",
					signal: AbortSignal.any([s.signal, AbortSignal.timeout(15e3)])
				}))).json();
				if (s.signal.aborted) return;
				if (r.source !== "kubernetes" || r.namespace !== t.namespace || r.app_id !== t.app_id || r.driver_pod !== t.driver_pod || !r.driver_uid || r.driver_uid !== t.driver_uid || !r.driver_logs) {
					o(void 0), c("The live driver does not match this run. No replacement data is shown.");
					return;
				}
				c(""), o({
					app: r,
					at: /* @__PURE__ */ new Date()
				}), i = 0, ["Succeeded", "Failed"].includes(r.status) || (l = n);
			} catch (e) {
				if (s.signal.aborted) return;
				o(void 0);
				let t = e instanceof f ? e.status : null;
				(t === 429 || t !== null && t >= 500 || e instanceof TypeError || e instanceof DOMException && e.name === "TimeoutError") && n > 0 && i < 3 ? (l = n * 2 ** i++, c(`Unable to verify this driver. Retrying in ${l}s.`)) : c(t === 404 ? "The driver was not found. Its final status is unknown." : "Unable to verify this driver. Check access and refresh to try again.");
			} finally {
				s.signal.aborted || (u(!1), l > 0 && (r = window.setTimeout(d, l * 1e3)));
			}
		}
		function d() {
			document.hidden ? document.addEventListener("visibilitychange", d, {
				once: !0,
				signal: s.signal
			}) : l();
		}
		return d(), () => {
			s.abort(), window.clearTimeout(r);
		};
	}, [
		e,
		t,
		n,
		d
	]), {
		snapshot: i,
		error: s,
		loading: l,
		refresh: () => m((e) => e + 1)
	};
}
function ot({ app: e, config: t, run: n }) {
	let [i, a] = r.useState("");
	return /* @__PURE__ */ x.jsxs("div", {
		className: "run-actions",
		children: [
			/* @__PURE__ */ x.jsxs("a", {
				className: "button button-secondary",
				href: s(t, e),
				children: [/* @__PURE__ */ x.jsx(j, { name: "logs" }), " Driver logs"]
			}),
			/* @__PURE__ */ x.jsxs("button", {
				className: "button button-secondary",
				onClick: async function() {
					let e = new URL(c(t, n), window.location.origin).href;
					try {
						await navigator.clipboard.writeText(e), a("Run link copied.");
					} catch {
						a("Copy unavailable. Bookmark this page or download the receipt.");
					}
				},
				children: [/* @__PURE__ */ x.jsx(j, { name: "copy" }), " Copy run link"]
			}),
			/* @__PURE__ */ x.jsx(at, { run: n }),
			/* @__PURE__ */ x.jsx("span", {
				className: "muted",
				role: "status",
				children: i
			})
		]
	});
}
function st({ config: e, run: t, transport: n }) {
	let { snapshot: r, error: i, loading: o, refresh: s } = L(e.basePath, t, e.refreshInterval), c = r?.app, l = c && ["Succeeded", "Failed"].includes(c.status);
	return /* @__PURE__ */ x.jsxs("section", {
		className: "run-view",
		children: [
			/* @__PURE__ */ x.jsxs("header", {
				className: "page-heading",
				children: [/* @__PURE__ */ x.jsxs("div", { children: [
					/* @__PURE__ */ x.jsxs("div", {
						className: "eyebrow",
						children: [t.namespace, " / DRIVER"]
					}),
					/* @__PURE__ */ x.jsx("h1", { children: c?.name || t.app_id }),
					/* @__PURE__ */ x.jsxs("p", {
						className: "page-description",
						children: ["Run identity · ", /* @__PURE__ */ x.jsx("span", {
							className: "mono",
							children: t.driver_uid
						})]
					})
				] }), /* @__PURE__ */ x.jsxs("button", {
					className: "button button-secondary refresh-button",
					disabled: o,
					onClick: s,
					children: [/* @__PURE__ */ x.jsx(j, {
						name: "refresh",
						className: o ? "spinning" : ""
					}), " Refresh"]
				})]
			}),
			i ? /* @__PURE__ */ x.jsx("div", {
				role: "alert",
				className: "notice notice-error",
				children: i
			}) : c ? /* @__PURE__ */ x.jsxs("div", {
				className: "run-card",
				children: [
					/* @__PURE__ */ x.jsxs("div", {
						className: "run-state",
						children: [/* @__PURE__ */ x.jsx(ve, { status: c.status }), /* @__PURE__ */ x.jsxs("span", {
							className: "muted",
							children: [
								/* @__PURE__ */ x.jsx(A, {
									label: "Driver",
									fetchedAt: r.at
								}),
								" ",
								l ? "Live refresh ended." : e.refreshInterval > 0 ? `Updates every ${e.refreshInterval}s.` : "Auto-refresh is off."
							]
						})]
					}),
					/* @__PURE__ */ x.jsx(ot, {
						app: c,
						config: e,
						run: t
					}),
					/* @__PURE__ */ x.jsx(xe, { selected: c }),
					/* @__PURE__ */ x.jsx(it, {
						config: e,
						app: c
					}),
					/* @__PURE__ */ x.jsx(P, {
						app: c,
						transport: n
					}, c.status)
				]
			}) : /* @__PURE__ */ x.jsx("p", {
				role: "status",
				children: "Verifying driver…"
			}),
			/* @__PURE__ */ x.jsxs("a", {
				className: "text-link",
				href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(t.namespace)}`),
				children: [
					/* @__PURE__ */ x.jsx(j, { name: "back" }),
					" All applications in ",
					t.namespace
				]
			})
		]
	});
}
// src/submitJob.ts
var ct = 1048576, lt = "spark-on-k8s/v1", ut = "SparkJob", dt = {
	cpu: "1",
	memory: "1024",
	memory_overhead: "512"
}, ft = [
	"IfNotPresent",
	"Always",
	"Never"
];
function pt(e, t = "Use a SparkJob JSON template with supported fields.") {
	if (!e) throw Error(t);
}
function mt(e, t) {
	let n = 0, r;
	try {
		r = JSON.parse(e, (e, t) => (t && typeof t == "object" && !Array.isArray(t) && (n += Object.keys(t).length), t));
	} catch {
		throw Error(`${t} must be valid JSON.`);
	}
	for (let t of e.matchAll(/"(?:[^"\\]|\\.)*"(\s*:)?/g)) t[1] && n--;
	return pt(n === 0, `${t} must have unique keys.`), r;
}
function ht(e, t) {
	return pt(e && typeof e == "object" && !Array.isArray(e)), t && pt(Object.keys(e).every((e) => t.includes(e)), "Unsupported template fields. Use the remote CLI for jobs with advanced allocation settings."), e;
}
function gt(e, t) {
	return e === void 0 && t !== void 0 ? t : (pt(typeof e == "string" && e.trim() && !/[\r\n]/.test(e)), e);
}
function _t(e, t = 0) {
	return pt(typeof e == "number" && Number.isSafeInteger(e) && e >= t, `Enter a whole number of at least ${t} for each resource or count.`), String(e);
}
function vt(e = {}) {
	let t = ht(e, Object.keys(dt));
	return {
		cpu: t.cpu === void 0 ? dt.cpu : _t(t.cpu, 1),
		memory: t.memory === void 0 ? dt.memory : _t(t.memory, 1),
		memory_overhead: t.memory_overhead === void 0 ? dt.memory_overhead : _t(t.memory_overhead)
	};
}
var yt = [
	"spark.sql.shuffle.partitions",
	"spark.default.parallelism",
	"spark.sql.adaptive.enabled",
	"spark.sql.adaptive.coalescePartitions.enabled",
	"spark.sql.autoBroadcastJoinThreshold",
	"spark.sql.broadcastTimeout",
	"spark.sql.session.timeZone"
];
function bt(e) {
	let t = e.app_arguments === void 0 ? [] : e.app_arguments;
	pt(Array.isArray(t) && t.every((e) => typeof e == "string"), "Arguments must be a JSON list of strings, such as [\"--date\", \"2026-04-15\"].");
	let n = ht(e.spark_conf === void 0 ? {} : e.spark_conf);
	pt(Object.entries(n).every(([e, t]) => yt.includes(e) && (typeof t == "string" || typeof t == "boolean" || Number.isSafeInteger(t))), "Use supported Spark tuning keys with string, integer or boolean values.");
	let r = ht(e.driver_labels === void 0 ? {} : e.driver_labels);
	return pt(Object.values(r).every((e) => typeof e == "string"), "Label values must be strings."), {
		...t.length && { app_arguments: t },
		...Object.keys(n).length && { spark_conf: n },
		...Object.keys(r).length && { driver_labels: r }
	};
}
function xt(e, t) {
	let n = ht(mt(e, "Template"), [
		"apiVersion",
		"kind",
		"metadata",
		"spec"
	]);
	pt(n.apiVersion === lt && n.kind === ut);
	let r = gt(ht(n.metadata, ["name"]).name), i = ht(n.spec, [
		"image",
		"app_path",
		"namespace",
		"service_account",
		"class_name",
		"image_pull_policy",
		"max_runtime",
		"app_arguments",
		"spark_conf",
		"driver_labels",
		"driver_resources",
		"executor_resources",
		"executor_instances"
	]), a = gt(i.namespace, "default");
	pt((!t.namespaces || t.namespaces.includes(a)) && (t.namespaceEditable !== !1 || a === t.namespace), "This template uses a namespace outside the current console scope.");
	let o = gt(i.service_account, "spark");
	pt([
		r,
		a,
		o
	].every((e) => e.length <= 63), "Job name, namespace and service account must each be at most 63 characters.");
	let s = gt(i.image_pull_policy, ft[0]);
	pt(ft.includes(s));
	let c = ht(i.executor_instances === void 0 ? {} : i.executor_instances, [
		"initial",
		"min",
		"max"
	]), l = c.max !== void 0 || c.min !== void 0, u = c.min === void 0 ? "0" : _t(c.min);
	pt(!l || c.max !== void 0, "Dynamic allocation requires a maximum executor count.");
	let d = bt(i);
	return {
		name: r,
		namespace: a,
		image: gt(i.image),
		app_path: gt(i.app_path),
		service_account: o,
		class_name: gt(i.class_name, ""),
		image_pull_policy: s,
		max_runtime: i.max_runtime === void 0 ? "" : _t(i.max_runtime, 1),
		driver_resources: vt(i.driver_resources),
		executor_resources: vt(i.executor_resources),
		dynamic: l,
		min: u,
		max: l ? _t(c.max) : "4",
		initial: c.initial === void 0 ? l ? u : "2" : _t(c.initial),
		app_arguments: JSON.stringify(d.app_arguments) ?? "",
		spark_conf: JSON.stringify(d.spark_conf) ?? "",
		driver_labels: JSON.stringify(d.driver_labels) ?? ""
	};
}
function St(e) {
	return {
		cpu: +e.cpu,
		memory: +e.memory,
		memory_overhead: +e.memory_overhead
	};
}
function Ct(e) {
	let { name: t, namespace: n, image: r, app_path: i, service_account: a, class_name: o, image_pull_policy: s, max_runtime: c, initial: l, dynamic: u, min: d, max: f, app_arguments: p, spark_conf: m, driver_labels: h } = e;
	pt(!u || +d <= +l && +l <= +f, "Initial executors must fall between the minimum and maximum.");
	let g = {
		namespace: n,
		service_account: a,
		image: r,
		app_path: i,
		image_pull_policy: s,
		...o && { class_name: o },
		...c && { max_runtime: +c },
		driver_resources: St(e.driver_resources),
		executor_resources: St(e.executor_resources),
		executor_instances: {
			initial: +l,
			...u && {
				min: +d,
				max: +f
			}
		},
		...bt({
			app_arguments: mt(p || "[]", "Arguments"),
			spark_conf: mt(m || "{}", "Spark configuration"),
			driver_labels: mt(h || "{}", "Driver labels")
		})
	}, _ = {
		apiVersion: lt,
		kind: ut,
		metadata: { name: t },
		spec: g
	}, v = JSON.stringify(_, null, 2) + "\n";
	return pt(new Blob([v]).size <= ct, "The job exceeds the 1 MiB request limit."), {
		json: v,
		job: _
	};
}
function wt(e) {
	let t = (e) => JSON.stringify(e).replace(/[\u007f-\u009f\u2028\u2029\ufffe\uffff]/g, (e) => "\\u" + e.charCodeAt(0).toString(16).padStart(4, "0"));
	return [
		`apiVersion: ${lt}`,
		`kind: ${ut}`,
		"metadata:",
		`  name: ${t(e.metadata.name)}`,
		"spec:",
		...Object.entries(e.spec).map(([e, n]) => `  ${e}: ${t(n)}`),
		""
	].join("\n");
}
var R = class extends Error {};
async function Tt(e, t, n, r) {
	let i = await fetch(a(e.basePath, "/jobs/v1/" + n), {
		method: "POST",
		headers: { "Content-Type": "application/json" },
		body: t.json,
		signal: AbortSignal.timeout(3e4),
		credentials: "same-origin",
		mode: "same-origin",
		redirect: "error"
	});
	r(i.headers.get("X-Request-ID"));
	let o = await i.json();
	if (o.schema_version !== 1) throw Error();
	if ((i.status === 403 && o.error?.code === "policy_denied" || i.status === 422 && o.error?.code === "invalid_job") && typeof o.error.message == "string" && o.error.message) throw new R(o.error.message);
	let s = n === "plan", c = s ? o.plan : o.run, { spec: l } = t.job;
	if (i.status !== (s ? 200 : 201) || o.operation !== n || o.error !== null || c?.namespace !== l.namespace || typeof c.app_id != "string" || !/^[a-z][a-z0-9-]{0,54}[a-z0-9]$/.test(c.app_id) || c.driver_pod !== c.app_id + "-driver") throw Error();
	if (!s) {
		let { namespace: e, app_id: t, driver_pod: n, driver_uid: r } = c;
		if (r !== void 0 && (typeof r != "string" || !r.trim())) throw Error();
		return {
			namespace: e,
			app_id: t,
			driver_pod: n,
			driver_uid: r
		};
	}
	let { resources: u, capacity: d } = c, f = Array.isArray(u) ? u.filter((e) => e.kind === "Pod") : [], p = f[0];
	if (c.schema_version !== 1 || c.preview !== !0 || f.length !== 1 || p.metadata.namespace !== l.namespace || p.metadata.name !== c.driver_pod || p.spec.serviceAccountName !== l.service_account || p.spec.containers[0].image !== l.image) throw Error();
	let m = d?.total_requests?.maximum;
	return {
		resources: u,
		peak: Number.isFinite(m?.cpu_cores) && Number.isFinite(m?.memory_mib) ? m : void 0
	};
}
// src/Submit.tsx
var Et = "button button-secondary", en = "button submit-primary", tn = {
	type: "number",
	required: !0,
	min: 0,
	max: 2 ** 53 - 1
}, nn = {
	required: !0,
	maxLength: 63,
	pattern: "[a-z0-9]([a-z0-9\\-]*[a-z0-9])?",
	title: "Use lowercase letters, digits and internal hyphens."
};
function rn({ draft: e }) {
	let { driver_resources: t, executor_resources: n, initial: r, min: i, max: a, dynamic: o } = e, s = +(o ? a : r), c = +t.cpu + s * +n.cpu, l = +t.memory + +t.memory_overhead + s * (+n.memory + +n.memory_overhead), u = [t, n].every((e) => +e.cpu >= 1 && +e.memory >= 1 && e.memory_overhead && +e.memory_overhead >= 0) && r && +r >= 0 && (!o || i && a && +i >= 0 && +i <= +r && +r <= +a) && [
		c,
		l,
		s,
		+r,
		...o ? [+i] : [],
		...Object.values(t).map(Number),
		...Object.values(n).map(Number)
	].every(Number.isSafeInteger);
	return /* @__PURE__ */ x.jsxs("section", {
		className: "submit-card submit-estimate",
		children: [
			/* @__PURE__ */ x.jsxs("h2", { children: [/* @__PURE__ */ x.jsx(j, { name: "layers" }), "Estimated peak"] }),
			/* @__PURE__ */ x.jsxs("dl", { children: [
				/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "CPU cores" }), /* @__PURE__ */ x.jsx("dd", { children: u ? c.toLocaleString() : "—" })] }),
				/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Memory · MiB" }), /* @__PURE__ */ x.jsx("dd", { children: u ? l.toLocaleString() : "—" })] }),
				/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Executors" }), /* @__PURE__ */ x.jsx("dd", { children: u ? s.toLocaleString() : "—" })] })
			] }),
			/* @__PURE__ */ x.jsxs("p", { children: [
				"Includes the driver, ",
				o ? "maximum" : "fixed",
				" executor count and memory overhead. Quota availability is unknown."
			] })
		]
	});
}
function an({ config: e }) {
	let [t, n] = r.useState(() => function(e) {
		return {
			name: "",
			namespace: e,
			service_account: "spark",
			image: "",
			app_path: "",
			image_pull_policy: ft[0],
			class_name: "",
			max_runtime: "",
			driver_resources: dt,
			executor_resources: dt,
			dynamic: !1,
			initial: "2",
			min: "0",
			max: "4",
			app_arguments: "",
			driver_labels: "",
			spark_conf: ""
		};
	}(e.namespace)), [i, o] = r.useState(""), [s, l] = r.useState(!1), u = r.useRef(!1), [f, p] = r.useState(), [m, h] = r.useState(), [g, _] = r.useState(null), v = r.useRef(null), y = r.useRef(null), b = r.useRef(null), S = e.namespaceEditable === !1 ? [e.namespace] : e.namespaces;
	function C(e) {
		u.current || (p(void 0), o(""), _(null), n({
			...t,
			...e
		}));
	}
	function w(e) {
		return {
			value: t[e],
			onChange: ({ target: t }) => C({ [e]: t.value })
		};
	}
	async function T(r) {
		if (u.current || r === "submit" && !f || (r === "json" || r === "yaml") && !y.current?.reportValidity()) return;
		u.current = !0, l(!0), o(""), _(null);
		let i = !1, a = !1;
		try {
			if (r instanceof File) {
				if (r.size > 1048576) throw Error("Choose a JSON template up to 1 MiB.");
				n(xt(await r.text(), e));
				return;
			}
			let o = f?.request ?? Ct(t);
			if (r === "json" || r === "yaml") {
				ae(r === "json" ? o.json : wt(o.job), `${t.name}.${r}`);
				return;
			}
			i = !0;
			let s = await Tt(e, o, r, _);
			"resources" in s ? p({
				request: o,
				preview: s
			}) : (a = !0, h(s));
		} catch (e) {
			if (p(void 0), r === "submit" && !(e instanceof R)) a = !0, h("unknown");
			else {
				let t = i && !(e instanceof R);
				o(t ? "Could not verify the plan. Check your gateway connection and access." : d(e)), requestAnimationFrame(() => b.current?.focus());
			}
		} finally {
			l(!1), u.current = a;
		}
	}
	let E = g && /* @__PURE__ */ x.jsxs("p", {
		className: "mono",
		children: ["Request ID · ", g]
	});
	if (m) {
		let n = m === "unknown";
		return /* @__PURE__ */ x.jsxs("section", {
			className: "submit-card submit-result",
			role: n ? "alert" : "status",
			children: [
				/* @__PURE__ */ x.jsxs("div", {
					className: "eyebrow",
					children: [
						t.namespace,
						" / ",
						t.name
					]
				}),
				/* @__PURE__ */ x.jsx("h1", { children: n ? "Submission outcome unknown" : "Job submitted" }),
				n ? /* @__PURE__ */ x.jsx("p", { children: "The job may already be running. Inspect existing applications and ask an operator to check for partial resources before retrying." }) : /* @__PURE__ */ x.jsxs(x.Fragment, { children: [/* @__PURE__ */ x.jsxs("p", { children: ["Application ID · ", /* @__PURE__ */ x.jsx("strong", { children: m.app_id })] }), /* @__PURE__ */ x.jsxs("p", { children: ["Driver pod · ", m.driver_pod] })] }),
				E,
				!n && !m.driver_uid && /* @__PURE__ */ x.jsx("p", { children: "The server did not return a driver UID. A verified receipt is unavailable." }),
				/* @__PURE__ */ x.jsxs("div", {
					className: "submit-buttons",
					children: [
						!n && m.driver_uid && /* @__PURE__ */ x.jsxs("a", {
							className: en,
							href: c(e, {
								...m,
								driver_uid: m.driver_uid
							}),
							children: ["View this run ", /* @__PURE__ */ x.jsx(j, { name: "arrow" })]
						}),
						/* @__PURE__ */ x.jsxs("a", {
							className: !n && m.driver_uid ? Et : en,
							href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(t.namespace)}`),
							children: ["View applications ", /* @__PURE__ */ x.jsx(j, { name: "arrow" })]
						}),
						!n && m.driver_uid && /* @__PURE__ */ x.jsx(at, { run: {
							...m,
							driver_uid: m.driver_uid
						} })
					]
				})
			]
		});
	}
	return /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
		/* @__PURE__ */ x.jsxs("header", {
			className: "page-heading submit-heading",
			children: [
				/* @__PURE__ */ x.jsxs("div", { children: [
					/* @__PURE__ */ x.jsx("div", {
						className: "eyebrow",
						children: "SPARK JOBS"
					}),
					/* @__PURE__ */ x.jsxs("h1", { children: ["Submit a job", /* @__PURE__ */ x.jsx("span", {
						className: "heading-dot",
						children: "."
					})] }),
					/* @__PURE__ */ x.jsx("p", {
						className: "page-description",
						children: "Build a SparkJob and review the server plan before starting a run."
					})
				] }),
				/* @__PURE__ */ x.jsxs("button", {
					className: Et,
					disabled: s,
					onClick: () => v.current?.click(),
					children: [/* @__PURE__ */ x.jsx(j, { name: "logs" }), "Import JSON template"]
				}),
				/* @__PURE__ */ x.jsx("input", {
					hidden: !0,
					ref: v,
					type: "file",
					accept: ".json,application/json",
					"aria-label": "JSON template",
					onChange: (e) => {
						let t = e.target.files?.[0];
						e.target.value = "", t && T(t);
					}
				})
			]
		}),
		/* @__PURE__ */ x.jsxs("form", {
			className: "submit-layout",
			ref: y,
			autoComplete: "off",
			onSubmit: (e) => {
				e.preventDefault(), T("plan");
			},
			children: [/* @__PURE__ */ x.jsxs("fieldset", {
				disabled: s || !!f,
				className: "submit-fields",
				children: [
					/* @__PURE__ */ x.jsxs("section", {
						className: "submit-card",
						children: [/* @__PURE__ */ x.jsxs("h2", { children: [/* @__PURE__ */ x.jsx(j, { name: "grid" }), "Application"] }), /* @__PURE__ */ x.jsxs("div", {
							className: "submit-grid",
							children: [
								/* @__PURE__ */ x.jsxs("label", {
									className: "submit-span",
									children: ["Job name", /* @__PURE__ */ x.jsx("input", {
										...w("name"),
										...nn,
										pattern: "[a-z]([a-z0-9\\-]*[a-z0-9])?",
										title: "Start with a lowercase letter. Use lowercase letters, digits and internal hyphens.",
										placeholder: "daily-report"
									})]
								}),
								/* @__PURE__ */ x.jsxs("label", { children: ["Namespace", S ? /* @__PURE__ */ x.jsx("select", {
									...w("namespace"),
									disabled: S.length === 1,
									required: !0,
									children: S.map((e) => /* @__PURE__ */ x.jsx("option", { children: e }, e))
								}) : /* @__PURE__ */ x.jsx("input", {
									...w("namespace"),
									...nn
								})] }),
								/* @__PURE__ */ x.jsxs("label", { children: ["Service account", /* @__PURE__ */ x.jsx("input", {
									...w("service_account"),
									...nn
								})] }),
								/* @__PURE__ */ x.jsxs("label", {
									className: "submit-span",
									children: ["Container image", /* @__PURE__ */ x.jsx("input", {
										...w("image"),
										required: !0,
										pattern: "\\S+",
										placeholder: "registry.example.com/data/report:1.0"
									})]
								}),
								/* @__PURE__ */ x.jsxs("label", {
									className: "submit-span",
									children: ["Application path", /* @__PURE__ */ x.jsx("input", {
										...w("app_path"),
										required: !0,
										pattern: "local:///.+",
										placeholder: "local:///opt/jobs/report.py",
										title: "Use a local:/// path inside the image."
									})]
								}),
								/* @__PURE__ */ x.jsxs("label", { children: ["Java class (optional)", /* @__PURE__ */ x.jsx("input", {
									...w("class_name"),
									placeholder: "com.example.Report"
								})] }),
								/* @__PURE__ */ x.jsxs("label", { children: ["Image pull policy", /* @__PURE__ */ x.jsx("select", {
									...w("image_pull_policy"),
									children: ft.map((e) => /* @__PURE__ */ x.jsx("option", { children: e }, e))
								})] })
							]
						})]
					}),
					/* @__PURE__ */ x.jsxs("section", {
						className: "submit-card",
						children: [
							/* @__PURE__ */ x.jsxs("h2", { children: [/* @__PURE__ */ x.jsx(j, { name: "layers" }), "Resources"] }),
							["driver_resources", "executor_resources"].map((e) => {
								let n = e === "driver_resources" ? "Driver" : "Per executor";
								return /* @__PURE__ */ x.jsxs("div", {
									className: "submit-grid submit-resources",
									children: [/* @__PURE__ */ x.jsx("strong", { children: n }), [
										"cpu",
										"memory",
										"memory_overhead"
									].map((r, i) => {
										let a = [
											"Cores",
											"Memory (MiB)",
											"Overhead (MiB)"
										][i];
										return /* @__PURE__ */ x.jsxs("label", { children: [a, /* @__PURE__ */ x.jsx("input", {
											...tn,
											min: i === 2 ? 0 : 1,
											"aria-label": n + " " + a,
											value: t[e][r],
											onChange: (n) => C({ [e]: {
												...t[e],
												[r]: n.target.value
											} })
										})] }, r);
									})]
								}, e);
							}),
							/* @__PURE__ */ x.jsxs("div", {
								className: "submit-grid",
								children: [
									/* @__PURE__ */ x.jsxs("label", { children: ["Allocation", /* @__PURE__ */ x.jsxs("select", {
										value: t.dynamic ? "dynamic" : "fixed",
										onChange: (e) => C({ dynamic: e.target.value === "dynamic" }),
										children: [/* @__PURE__ */ x.jsx("option", {
											value: "fixed",
											children: "Fixed"
										}), /* @__PURE__ */ x.jsx("option", {
											value: "dynamic",
											children: "Dynamic"
										})]
									})] }),
									/* @__PURE__ */ x.jsxs("label", { children: [t.dynamic ? "Initial executors" : "Executors", /* @__PURE__ */ x.jsx("input", {
										...tn,
										...w("initial")
									})] }),
									t.dynamic && /* @__PURE__ */ x.jsxs(x.Fragment, { children: [/* @__PURE__ */ x.jsxs("label", { children: ["Minimum executors", /* @__PURE__ */ x.jsx("input", {
										...tn,
										...w("min")
									})] }), /* @__PURE__ */ x.jsxs("label", { children: ["Maximum executors", /* @__PURE__ */ x.jsx("input", {
										...tn,
										...w("max")
									})] })] }),
									/* @__PURE__ */ x.jsxs("label", {
										className: "submit-span",
										children: ["Driver deadline (seconds, optional)", /* @__PURE__ */ x.jsx("input", {
											type: "number",
											min: 1,
											max: 2592e3,
											...w("max_runtime"),
											placeholder: "No deadline"
										})]
									})
								]
							})
						]
					}),
					/* @__PURE__ */ x.jsxs("section", {
						className: "submit-card",
						children: [
							/* @__PURE__ */ x.jsxs("h2", { children: [/* @__PURE__ */ x.jsx(j, { name: "terminal" }), "Arguments and settings"] }),
							/* @__PURE__ */ x.jsx("p", { children: "Optional JSON values must match the server policy. Keep credentials and secrets out of the job and its downloads." }),
							/* @__PURE__ */ x.jsxs("label", { children: ["Arguments", /* @__PURE__ */ x.jsx("textarea", {
								rows: 2,
								...w("app_arguments"),
								placeholder: "[\"--date\", \"2026-04-15\"]"
							})] }),
							/* @__PURE__ */ x.jsxs("label", { children: ["Spark configuration", /* @__PURE__ */ x.jsx("textarea", {
								rows: 2,
								...w("spark_conf"),
								placeholder: "{\"spark.sql.shuffle.partitions\": 16}"
							})] }),
							/* @__PURE__ */ x.jsxs("label", { children: ["Required driver labels", /* @__PURE__ */ x.jsx("textarea", {
								rows: 2,
								...w("driver_labels"),
								placeholder: "{\"cost-center\": \"cc-1001\"}"
							})] })
						]
					})
				]
			}), /* @__PURE__ */ x.jsxs("aside", {
				className: "submit-aside",
				children: [/* @__PURE__ */ x.jsx(rn, { draft: t }), /* @__PURE__ */ x.jsxs("section", {
					className: "submit-card",
					children: [
						/* @__PURE__ */ x.jsxs("button", {
							type: "submit",
							className: en,
							disabled: s || !!f,
							children: [
								s && !f ? "Working…" : "Plan job",
								" ",
								/* @__PURE__ */ x.jsx(j, { name: "arrow" })
							]
						}),
						/* @__PURE__ */ x.jsx("p", { children: "Checks the job against policy without creating Kubernetes resources." }),
						i && /* @__PURE__ */ x.jsxs("div", {
							role: "alert",
							ref: b,
							tabIndex: -1,
							children: [i, E]
						}),
						/* @__PURE__ */ x.jsxs("div", {
							className: "submit-buttons",
							children: [/* @__PURE__ */ x.jsxs("button", {
								type: "button",
								className: Et,
								disabled: s,
								onClick: () => T("json"),
								children: [/* @__PURE__ */ x.jsx(j, { name: "download" }), "JSON template"]
							}), /* @__PURE__ */ x.jsxs("button", {
								type: "button",
								className: Et,
								disabled: s,
								onClick: () => T("yaml"),
								children: [/* @__PURE__ */ x.jsx(j, { name: "download" }), "YAML"]
							})]
						})
					]
				})]
			})]
		}),
		f && /* @__PURE__ */ x.jsxs(ie, {
			title: "Review job plan",
			className: "submit-review",
			onClose: () => {
				u.current || p(void 0);
			},
			children: [
				/* @__PURE__ */ x.jsx("p", { children: "Policy checks passed. Submission starts a new run with its own application ID." }),
				/* @__PURE__ */ x.jsxs("dl", { children: [
					/* @__PURE__ */ x.jsx("dt", { children: "Job" }),
					/* @__PURE__ */ x.jsx("dd", { children: t.name }),
					/* @__PURE__ */ x.jsx("dt", { children: "Namespace" }),
					/* @__PURE__ */ x.jsx("dd", { children: t.namespace }),
					/* @__PURE__ */ x.jsx("dt", { children: "Service account" }),
					/* @__PURE__ */ x.jsx("dd", { children: t.service_account }),
					/* @__PURE__ */ x.jsx("dt", { children: "Image" }),
					/* @__PURE__ */ x.jsx("dd", { children: t.image }),
					/* @__PURE__ */ x.jsx("dt", { children: "Application" }),
					/* @__PURE__ */ x.jsx("dd", { children: t.app_path }),
					/* @__PURE__ */ x.jsx("dt", { children: "Server peak" }),
					/* @__PURE__ */ x.jsx("dd", { children: f.preview.peak ? `${f.preview.peak.cpu_cores} cores · ${f.preview.peak.memory_mib} MiB` : "Unavailable" })
				] }),
				/* @__PURE__ */ x.jsxs("details", { children: [/* @__PURE__ */ x.jsx("summary", { children: "Review exact job JSON" }), /* @__PURE__ */ x.jsx("pre", { children: f.request.json })] }),
				/* @__PURE__ */ x.jsxs("details", { children: [/* @__PURE__ */ x.jsx("summary", { children: "Planned Kubernetes resources" }), /* @__PURE__ */ x.jsx("pre", { children: JSON.stringify(f.preview.resources, null, 2) })] }),
				/* @__PURE__ */ x.jsxs("div", {
					className: "dialog-actions",
					children: [/* @__PURE__ */ x.jsx("button", {
						className: Et,
						disabled: s,
						onClick: () => p(void 0),
						children: "Back to edit"
					}), /* @__PURE__ */ x.jsxs("button", {
						className: en,
						disabled: s,
						onClick: () => T("submit"),
						children: [/* @__PURE__ */ x.jsx(j, { name: "play" }), s ? "Submitting…" : "Submit job"]
					})]
				})
			]
		})
	] });
}
// src/ConnectServers.tsx
var on = "/webserver/api/connect", sn = 900, cn = [
	"Running",
	"Pending",
	"Failed",
	"Succeeded",
	"Deleting",
	"Unknown"
];
function ln(e) {
	return e.status === "deleting" ? "Deleting" : e.driver_phase || "Unknown";
}
function un(e, t) {
	return e.status === "terminated" || e.status === "deleting" || e.max_runtime == null || e.remaining_seconds == null ? 1e400 : t + e.remaining_seconds * 1e3;
}
function dn(e, t) {
	let n = Math.max(e.observed, t);
	return Math.max(0, Math.ceil((e.deadline - n) / 1e3));
}
function fn(e) {
	if (e < 60) return `${e}s`;
	if (e < 3600) return `${Math.floor(e / 60)}m`;
	let t = Math.floor(e / 3600);
	return t >= 24 ? `${Math.floor(t / 24)}d ${t % 24}h` : `${t}h ${Math.floor(e / 60) % 60}m`;
}
function pn({ server: e, now: t }) {
	let { max_runtime: n, status: r } = e;
	if (n == null) return /* @__PURE__ */ x.jsx("span", {
		className: "muted",
		children: "No runtime limit"
	});
	if (r === "terminated" || r === "deleting") return /* @__PURE__ */ x.jsxs("span", { children: [fn(n), " limit"] });
	if (!Number.isFinite(e.deadline)) return /* @__PURE__ */ x.jsxs("span", { children: [fn(n), " limit · Deadline unknown"] });
	let i = dn(e, t);
	return /* @__PURE__ */ x.jsxs("div", {
		className: i <= sn ? "connect-warning" : "",
		children: [
			/* @__PURE__ */ x.jsx("strong", { children: i ? `${fn(i)} left` : "Deadline reached" }),
			" ·",
			" ",
			fn(n),
			" limit",
			/* @__PURE__ */ x.jsx("progress", {
				"aria-label": "Runtime used",
				max: n,
				value: n - i
			})
		]
	});
}
function mn({ config: e, onNamespaceChange: t }) {
	let { namespace: n } = e, [i, o] = r.useState(n), [s, c] = r.useState([]), [l, u] = r.useState(""), [f, m] = r.useState("all"), [h, g] = r.useState(!1), [_, v] = r.useState("default"), [y, b] = r.useState(null), [S, C] = r.useState(!1), [w, T] = r.useState(null), [E, ee] = r.useState(!0), [D, te] = r.useState(""), [O, k] = r.useState(""), [A, ne] = r.useState(Date.now), re = r.useRef(null), ie = r.useCallback(async (t) => {
		re.current?.abort();
		let r = new AbortController();
		re.current = r, ee(!0), te(""), t || (b(null), c([]));
		try {
			let i = new URLSearchParams({ namespace: n });
			t && i.set("continue_from", t);
			let o = await (await p(await fetch(a(e.basePath, on + "?" + i), {
				signal: AbortSignal.any([r.signal, AbortSignal.timeout(3e4)]),
				credentials: "same-origin"
			}))).json();
			if (r.signal.aborted) return;
			if (!Array.isArray(o?.items) || o.items.some((e) => e?.namespace !== n || typeof e.app_id != "string" || typeof e.driver_uid != "string" || !e.driver_uid)) throw Error("Invalid server list for this namespace.");
			let s = Date.now(), l = o.items.map((e) => ({
				...e,
				observed: s,
				deadline: un(e, s)
			}));
			c((e) => t ? [...e, ...l] : l), b(o.next_cursor), C(o.allow_delete === !0 && e.allowDelete), ne(s);
		} catch (e) {
			r.signal.aborted || te(d(e));
		} finally {
			r.signal.aborted || ee(!1);
		}
	}, [
		e.basePath,
		n,
		e.allowDelete
	]);
	r.useEffect(() => {
		ie();
		let e = window.setInterval(() => ne(Date.now()), 1e4);
		return () => {
			re.current?.abort(), window.clearInterval(e);
		};
	}, [ie]);
	let M = r.useMemo(() => _ === "deadline" ? [...s].sort((e, t) => e.deadline - t.deadline) : s, [s, _]), N = l.trim().toLowerCase(), ae = M.filter((e) => dn(e, A) <= sn), oe = (h ? ae : M).filter((e) => (f === "all" || ln(e) === f) && (!N || e.app_id.toLowerCase().includes(N) || e.name?.toLowerCase().includes(N))), se = !!N || f !== "all" || h;
	return /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
		/* @__PURE__ */ x.jsxs("header", {
			className: "page-heading",
			children: [/* @__PURE__ */ x.jsxs("div", { children: [
				/* @__PURE__ */ x.jsx("div", {
					className: "eyebrow",
					children: "SPARK ON KUBERNETES"
				}),
				/* @__PURE__ */ x.jsxs("h1", {
					tabIndex: -1,
					children: ["Spark Connect", /* @__PURE__ */ x.jsx("span", {
						className: "heading-dot",
						children: "."
					})]
				}),
				/* @__PURE__ */ x.jsx("p", {
					className: "page-description",
					children: "Inspect labeled server drivers. Verify a receipt to check Services and session activity."
				})
			] }), /* @__PURE__ */ x.jsxs("button", {
				className: "button button-secondary refresh-button",
				disabled: E,
				onClick: () => {
					k(""), ie();
				},
				children: [/* @__PURE__ */ x.jsx(j, {
					name: "refresh",
					className: E ? "spinning" : ""
				}), " Refresh"]
			})]
		}),
		/* @__PURE__ */ x.jsxs("div", {
			className: "scope-bar connect-scope",
			children: [e.namespaceEditable === !1 ? /* @__PURE__ */ x.jsxs("span", {
				className: "namespace-label",
				children: ["Namespace ", /* @__PURE__ */ x.jsx("strong", { children: n })]
			}) : /* @__PURE__ */ x.jsxs("form", {
				className: "namespace-form",
				onSubmit: (e) => {
					e.preventDefault(), t(i);
				},
				children: [/* @__PURE__ */ x.jsxs("label", {
					htmlFor: "connect-scope",
					children: [/* @__PURE__ */ x.jsx(j, { name: "layers" }), " Namespace"]
				}), e.namespaces?.length ? /* @__PURE__ */ x.jsx("select", {
					id: "connect-scope",
					value: n,
					onChange: (e) => t(e.target.value),
					children: e.namespaces.map((e) => /* @__PURE__ */ x.jsx("option", { children: e }, e))
				}) : /* @__PURE__ */ x.jsxs(x.Fragment, { children: [/* @__PURE__ */ x.jsx("input", {
					id: "connect-scope",
					value: i,
					onChange: (e) => o(e.target.value),
					maxLength: 63,
					pattern: "[a-z0-9](([a-z0-9]|-)*[a-z0-9])?",
					required: !0,
					autoComplete: "off",
					spellCheck: !1
				}), /* @__PURE__ */ x.jsx("button", {
					type: "submit",
					className: "button button-small button-secondary",
					disabled: !i || i === n,
					children: "Apply"
				})] })]
			}), /* @__PURE__ */ x.jsxs("button", {
				className: `button button-small ${h ? "button-active" : "button-secondary"}`,
				"aria-pressed": h,
				onClick: () => g(!h),
				children: [
					/* @__PURE__ */ x.jsx(j, { name: "clock" }),
					" 15 min left or less · ",
					ae.length,
					" loaded"
				]
			})]
		}),
		O && /* @__PURE__ */ x.jsx("p", {
			role: "status",
			className: "notice notice-info",
			children: O
		}),
		D && /* @__PURE__ */ x.jsx("p", {
			role: "alert",
			className: "notice notice-error",
			children: D
		}),
		!D && !s.length && !y && !E && /* @__PURE__ */ x.jsxs("div", {
			role: "status",
			className: "empty-state",
			children: [
				"No Connect drivers found in ",
				n,
				"."
			]
		}),
		s.length > 0 && /* @__PURE__ */ x.jsxs("section", {
			className: "applications-card connect-list",
			"aria-label": "Connect servers",
			children: [
				/* @__PURE__ */ x.jsxs("div", {
					className: "table-toolbar application-controls",
					children: [/* @__PURE__ */ x.jsxs("div", {
						className: "section-title",
						children: [/* @__PURE__ */ x.jsx("h2", { children: "Servers" }), /* @__PURE__ */ x.jsxs("span", {
							className: "count-pill",
							role: "status",
							children: [
								se && `${oe.length} of `,
								s.length,
								" loaded",
								y ? " · More available" : ""
							]
						})]
					}), /* @__PURE__ */ x.jsxs("div", {
						className: "table-filters",
						children: [
							/* @__PURE__ */ x.jsxs("label", {
								className: "search-field",
								children: [
									/* @__PURE__ */ x.jsx(j, { name: "search" }),
									/* @__PURE__ */ x.jsx("span", {
										className: "sr-only",
										children: "Search loaded Connect servers"
									}),
									/* @__PURE__ */ x.jsx("input", {
										type: "search",
										placeholder: "Name or application ID…",
										value: l,
										onChange: (e) => u(e.target.value)
									})
								]
							}),
							/* @__PURE__ */ x.jsxs("label", {
								className: "status-select",
								children: [/* @__PURE__ */ x.jsx("span", {
									className: "sr-only",
									children: "Filter by driver status"
								}), /* @__PURE__ */ x.jsxs("select", {
									value: f,
									onChange: (e) => m(e.target.value),
									children: [/* @__PURE__ */ x.jsx("option", {
										value: "all",
										children: "All statuses"
									}), cn.map((e) => /* @__PURE__ */ x.jsx("option", { children: e }, e))]
								})]
							}),
							/* @__PURE__ */ x.jsxs("label", {
								className: "status-select",
								children: [/* @__PURE__ */ x.jsx("span", {
									className: "sr-only",
									children: "Sort loaded Connect servers"
								}), /* @__PURE__ */ x.jsxs("select", {
									value: _,
									onChange: (e) => v(e.target.value),
									children: [/* @__PURE__ */ x.jsx("option", {
										value: "default",
										children: "Default order"
									}), /* @__PURE__ */ x.jsx("option", {
										value: "deadline",
										children: "Deadline first"
									})]
								})]
							})
						]
					})]
				}),
				!oe.length && /* @__PURE__ */ x.jsxs("div", {
					className: "empty-state",
					children: [
						/* @__PURE__ */ x.jsx("h3", { children: "No matching servers on loaded pages" }),
						y && /* @__PURE__ */ x.jsx("p", { children: "Load more to search additional servers." }),
						/* @__PURE__ */ x.jsx("button", {
							className: "button button-secondary",
							onClick: () => {
								u(""), m("all"), g(!1);
							},
							children: "Clear filters"
						})
					]
				}),
				oe.map((e) => {
					let t = Math.max(0, Math.floor((A - e.observed) / 1e3));
					return /* @__PURE__ */ x.jsxs("article", {
						className: "connect-row",
						children: [
							/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("h2", { children: e.name || e.app_id }), /* @__PURE__ */ x.jsx("span", {
								className: "mono",
								children: e.app_id
							})] }),
							/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx(ve, { status: ln(e) }), /* @__PURE__ */ x.jsxs("span", {
								className: "muted",
								children: [e.spark_version && `Spark ${e.spark_version} · `, e.age_seconds == null ? "Age unknown" : `Age ${fn(e.age_seconds + t)}`]
							})] }),
							/* @__PURE__ */ x.jsx(pn, {
								server: e,
								now: A
							}),
							/* @__PURE__ */ x.jsxs("button", {
								className: "button button-secondary button-small",
								disabled: E,
								onClick: () => T(e),
								"aria-label": `Inspect ${e.app_id}`,
								children: ["Inspect ", /* @__PURE__ */ x.jsx(j, { name: "arrow" })]
							})
						]
					}, e.driver_uid);
				})
			]
		}),
		E && /* @__PURE__ */ x.jsx("p", {
			role: "status",
			className: "empty-state",
			children: "Loading servers…"
		}),
		y && !E && /* @__PURE__ */ x.jsx("button", {
			className: "button button-secondary connect-more",
			onClick: () => void ie(y),
			children: "Load more"
		}),
		w && /* @__PURE__ */ x.jsx(gn, {
			server: w,
			config: e,
			allowDelete: S,
			close: () => T(null),
			onDeleted: (e) => {
				T(null), k(e), ie();
			}
		})
	] });
}
async function hn(e, t) {
	if (e.size > 65536) throw Error("Choose a receipt no larger than 64 KiB.");
	let n = await e.text(), r;
	try {
		r = JSON.parse(n);
	} catch {
		throw Error("Choose a JSON server receipt.");
	}
	let i = r?.server, a = i?.run;
	if (r?.schema_version !== 1 || !i || !a || Object.keys(r).length !== 2 || Object.keys(i).length !== 5 || Object.keys(a).length !== 4 || typeof i.service_uid != "string" || typeof i.driver_service_uid != "string" || i.service_name !== t.app_id + "-connect" || !Number.isInteger(i.port) || a.namespace !== t.namespace || a.app_id !== t.app_id || a.driver_pod !== t.driver_pod || a.driver_uid !== t.driver_uid) throw Error("Choose the original receipt for this driver and namespace.");
	return n;
}
function gn({ server: e, config: t, allowDelete: n, close: i, onDeleted: o }) {
	let [s, c] = r.useState(null), [l, u] = r.useState(!1), [f, m] = r.useState(""), [h, g] = r.useState(!1), [_, v] = r.useState(""), { namespace: y, app_id: b } = e, S = s?.observation, C = on + "/" + encodeURIComponent(y) + "/" + encodeURIComponent(b);
	async function w(n, r) {
		return (await p(await fetch(a(t.basePath, C + (r ? "" : "/status")), {
			method: r ? "DELETE" : "POST",
			credentials: "same-origin",
			redirect: "error",
			signal: AbortSignal.timeout(3e4),
			headers: {
				"Content-Type": "application/json",
				"X-Spark-Driver-Uid": e.driver_uid,
				...r ? { "X-Spark-Confirm-Delete": b } : {}
			},
			body: n
		}))).json();
	}
	async function T(t) {
		m(""), u(!0), c(null);
		try {
			let n = await hn(t, e), r = await w(n, !1);
			if (!Array.isArray(r?.missing) || typeof r.status != "string" || typeof r.endpoint != "string" || r.missing.some((e) => typeof e != "string") || r.activity != null && ![r.activity.active_sessions, r.activity.active_operations].every((e) => Number.isSafeInteger(e) && e >= 0)) throw Error("Invalid server status. Verify the receipt again.");
			c({
				receipt: n,
				observation: r
			});
		} catch (e) {
			m(d(e));
		} finally {
			u(!1);
		}
	}
	async function E() {
		if (s && n && _ === b && !l) {
			u(!0);
			try {
				let e = await w(s.receipt, !0);
				if (e.status === "absent") o(`${b} is already absent.`);
				else if (e.status === "deletion_requested") o(`Deletion requested for ${b}. Kubernetes cleanup can take time.`);
				else throw Error("Unexpected response.");
			} catch (e) {
				m(`${d(e)} Deletion could be incomplete. Verify the receipt again before retrying.`), c(null), g(!1), v("");
			} finally {
				u(!1);
			}
		}
	}
	return /* @__PURE__ */ x.jsxs(ie, {
		title: h ? "Delete Connect server?" : e.name || b,
		onClose: () => {
			l || i();
		},
		className: "connect-dialog",
		children: [
			/* @__PURE__ */ x.jsxs("dl", {
				className: "detail-grid",
				children: [
					/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Application ID" }), /* @__PURE__ */ x.jsx("dd", {
						className: "mono",
						children: b
					})] }),
					/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Namespace" }), /* @__PURE__ */ x.jsx("dd", { children: y })] }),
					/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Driver" }), /* @__PURE__ */ x.jsx("dd", { children: e.driver_pod })] }),
					/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Driver UID" }), /* @__PURE__ */ x.jsx("dd", {
						className: "mono",
						children: e.driver_uid
					})] }),
					!h && /* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Image" }), /* @__PURE__ */ x.jsx("dd", { children: e.image || "Unknown" })] })
				]
			}),
			f && /* @__PURE__ */ x.jsx("p", {
				role: "alert",
				className: "notice notice-error",
				children: f
			}),
			!h && /* @__PURE__ */ x.jsxs("label", {
				className: "connect-input",
				children: [
					"Server receipt",
					/* @__PURE__ */ x.jsx("span", {
						className: "muted",
						children: "Choose the JSON file saved by connect server create. The API checks the recorded resource identities."
					}),
					/* @__PURE__ */ x.jsx("input", {
						type: "file",
						accept: ".json,application/json",
						disabled: l,
						onChange: (e) => {
							let t = e.target.files?.[0];
							e.target.value = "", t && T(t);
						}
					})
				]
			}),
			l && /* @__PURE__ */ x.jsx("p", {
				role: "status",
				children: h ? "Requesting deletion…" : "Verifying receipt…"
			}),
			S && /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
				S.missing.length ? /* @__PURE__ */ x.jsxs("p", {
					className: "notice notice-warning",
					role: "status",
					children: ["Missing resources · ", S.missing.join(", ")]
				}) : /* @__PURE__ */ x.jsxs("p", {
					className: "notice notice-success",
					role: "status",
					children: ["Resource identities verified · ", S.status]
				}),
				/* @__PURE__ */ x.jsxs("dl", {
					className: "detail-grid",
					children: [
						/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Active sessions" }), /* @__PURE__ */ x.jsx("dd", { children: S.activity?.active_sessions ?? "Unknown" })] }),
						/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Active operations" }), /* @__PURE__ */ x.jsx("dd", { children: S.activity?.active_operations ?? "Unknown" })] }),
						S.driver_reason && /* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Driver reason" }), /* @__PURE__ */ x.jsx("dd", { children: S.driver_reason })] })
					]
				}),
				!h && S.missing.length === 0 && /* @__PURE__ */ x.jsxs("p", {
					className: "connect-endpoint",
					children: [
						"Private endpoint ",
						/* @__PURE__ */ x.jsx("code", { children: S.endpoint }),
						" · Query readiness unchecked"
					]
				}),
				n && s && !S.missing.includes("driver") && (h ? /* @__PURE__ */ x.jsxs(x.Fragment, { children: [/* @__PURE__ */ x.jsxs("label", {
					className: "connect-input",
					children: [
						"Type ",
						b,
						" to confirm",
						/* @__PURE__ */ x.jsx("span", {
							className: "muted",
							children: "This stops the driver and removes its Services. Activity can change. Connected clients will lose their sessions."
						}),
						/* @__PURE__ */ x.jsx("input", {
							autoComplete: "off",
							spellCheck: !1,
							value: _,
							onChange: (e) => v(e.target.value),
							disabled: l
						})
					]
				}), /* @__PURE__ */ x.jsxs("div", {
					className: "dialog-actions",
					children: [/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						disabled: l,
						onClick: () => {
							g(!1), v("");
						},
						children: "Cancel"
					}), /* @__PURE__ */ x.jsx("button", {
						className: "button button-danger",
						disabled: l || _ !== b,
						onClick: () => void E(),
						children: "Confirm deletion"
					})]
				})] }) : /* @__PURE__ */ x.jsx("div", {
					className: "dialog-actions destructive-actions",
					children: /* @__PURE__ */ x.jsx("button", {
						className: "button button-danger-outline",
						onClick: () => g(!0),
						children: "Delete server"
					})
				}))
			] })
		]
	});
}
// node_modules/scheduler/cjs/scheduler.production.js
var _n = /* @__PURE__ */ e(((e) => {
	function t(e, t) {
		var n = e.length;
		for (e.push(t); 0 < n;) {
			var r = n - 1 >>> 1, a = e[r];
			if (0 < i(a, t)) e[r] = t, e[n] = a, n = r;
			else break;
		}
	}
	function n(e) {
		return e.length === 0 ? null : e[0];
	}
	function r(e) {
		if (e.length === 0) return null;
		var t = e[0], n = e.pop();
		if (n !== t) {
			e[0] = n;
			for (var r = 0, a = e.length, o = a >>> 1; r < o;) {
				var s = 2 * (r + 1) - 1, c = e[s], l = s + 1, u = e[l];
				if (0 > i(c, n)) l < a && 0 > i(u, c) ? (e[r] = u, e[l] = n, r = l) : (e[r] = c, e[s] = n, r = s);
				else if (l < a && 0 > i(u, n)) e[r] = u, e[l] = n, r = l;
				else break;
			}
		}
		return t;
	}
	function i(e, t) {
		var n = e.sortIndex - t.sortIndex;
		return n === 0 ? e.id - t.id : n;
	}
	if (e.unstable_now = void 0, typeof performance == "object" && typeof performance.now == "function") {
		var a = performance;
		e.unstable_now = function() {
			return a.now();
		};
	} else {
		var o = Date, s = o.now();
		e.unstable_now = function() {
			return o.now() - s;
		};
	}
	var c = [], l = [], u = 1, d = null, f = 3, p = !1, m = !1, h = !1, g = !1, _ = typeof setTimeout == "function" ? setTimeout : null, v = typeof clearTimeout == "function" ? clearTimeout : null, y = typeof setImmediate < "u" ? setImmediate : null;
	function b(e) {
		for (var i = n(l); i !== null;) {
			if (i.callback === null) r(l);
			else if (i.startTime <= e) r(l), i.sortIndex = i.expirationTime, t(c, i);
			else break;
			i = n(l);
		}
	}
	function x(e) {
		if (h = !1, b(e), !m) {
			if (n(c) !== null) m = !0, S || (S = !0, D());
			else {
				var t = n(l);
				t !== null && k(x, t.startTime - e);
			}
		}
	}
	var S = !1, C = -1, w = 5, T = -1;
	function E() {
		return g ? !0 : !(e.unstable_now() - T < w);
	}
	function ee() {
		if (g = !1, S) {
			var t = e.unstable_now();
			T = t;
			var i = !0;
			try {
				e: {
					m = !1, h && (h = !1, v(C), C = -1), p = !0;
					var a = f;
					try {
						t: {
							for (b(t), d = n(c); d !== null && !(d.expirationTime > t && E());) {
								var o = d.callback;
								if (typeof o == "function") {
									d.callback = null, f = d.priorityLevel;
									var s = o(d.expirationTime <= t);
									if (t = e.unstable_now(), typeof s == "function") {
										d.callback = s, b(t), i = !0;
										break t;
									}
									d === n(c) && r(c), b(t);
								} else r(c);
								d = n(c);
							}
							if (d !== null) i = !0;
							else {
								var u = n(l);
								u !== null && k(x, u.startTime - t), i = !1;
							}
						}
						break e;
					} finally {
						d = null, f = a, p = !1;
					}
					i = void 0;
				}
			} finally {
				i ? D() : S = !1;
			}
		}
	}
	var D;
	if (typeof y == "function") D = function() {
		y(ee);
	};
	else if (typeof MessageChannel < "u") {
		var te = new MessageChannel(), O = te.port2;
		te.port1.onmessage = ee, D = function() {
			O.postMessage(null);
		};
	} else D = function() {
		_(ee, 0);
	};
	function k(t, n) {
		C = _(function() {
			t(e.unstable_now());
		}, n);
	}
	e.unstable_IdlePriority = 5, e.unstable_ImmediatePriority = 1, e.unstable_LowPriority = 4, e.unstable_NormalPriority = 3, e.unstable_Profiling = null, e.unstable_UserBlockingPriority = 2, e.unstable_cancelCallback = function(e) {
		e.callback = null;
	}, e.unstable_forceFrameRate = function(e) {
		0 > e || 125 < e ? console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported") : w = 0 < e ? Math.floor(1e3 / e) : 5;
	}, e.unstable_getCurrentPriorityLevel = function() {
		return f;
	}, e.unstable_next = function(e) {
		switch (f) {
			case 1:
			case 2:
			case 3:
				var t = 3;
				break;
			default: t = f;
		}
		var n = f;
		f = t;
		try {
			return e();
		} finally {
			f = n;
		}
	}, e.unstable_requestPaint = function() {
		g = !0;
	}, e.unstable_runWithPriority = function(e, t) {
		switch (e) {
			case 1:
			case 2:
			case 3:
			case 4:
			case 5: break;
			default: e = 3;
		}
		var n = f;
		f = e;
		try {
			return t();
		} finally {
			f = n;
		}
	}, e.unstable_scheduleCallback = function(r, i, a) {
		var o = e.unstable_now();
		switch (typeof a == "object" && a ? (a = a.delay, a = typeof a == "number" && 0 < a ? o + a : o) : a = o, r) {
			case 1:
				var s = -1;
				break;
			case 2:
				s = 250;
				break;
			case 5:
				s = 0x3fffffff;
				break;
			case 4:
				s = 1e4;
				break;
			default: s = 5e3;
		}
		return s = a + s, r = {
			id: u++,
			callback: i,
			priorityLevel: r,
			startTime: a,
			expirationTime: s,
			sortIndex: -1
		}, a > o ? (r.sortIndex = a, t(l, r), n(c) === null && r === n(l) && (h ? (v(C), C = -1) : h = !0, k(x, a - o))) : (r.sortIndex = s, t(c, r), m || p || (m = !0, S || (S = !0, D()))), r;
	}, e.unstable_shouldYield = E, e.unstable_wrapCallback = function(e) {
		var t = f;
		return function() {
			var n = f;
			f = t;
			try {
				return e.apply(this, arguments);
			} finally {
				f = n;
			}
		};
	};
})), vn = /* @__PURE__ */ e(((e, t) => {
	t.exports = _n();
})), yn = /* @__PURE__ */ e(((e) => {
	var t = n();
	function r(e) {
		var t = "https://react.dev/errors/" + e;
		if (1 < arguments.length) {
			t += "?args[]=" + encodeURIComponent(arguments[1]);
			for (var n = 2; n < arguments.length; n++) t += "&args[]=" + encodeURIComponent(arguments[n]);
		}
		return "Minified React error #" + e + "; visit " + t + " for the full message or use the non-minified dev environment for full errors and additional helpful warnings.";
	}
	function i() {}
	var a = {
		d: {
			f: i,
			r: function() {
				throw Error(r(522));
			},
			D: i,
			C: i,
			L: i,
			m: i,
			X: i,
			S: i,
			M: i
		},
		p: 0,
		findDOMNode: null
	}, o = Symbol.for("react.portal"), s = Symbol.for("react.recoverable"), c = Symbol.for("react.optimistic_key"), l = t.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;
	function u(e, t) {
		if (e === "font") return "";
		if (typeof t == "string") return t === "use-credentials" ? t : "";
	}
	e.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE = a, e.browser = function(e) {
		return {
			$$typeof: s,
			_reason: e
		};
	}, e.createPortal = function(e, t) {
		var n = 2 < arguments.length && arguments[2] !== void 0 ? arguments[2] : null;
		if (!t || t.nodeType !== 1 && t.nodeType !== 9 && t.nodeType !== 11) throw Error(r(299));
		return function(e, t, n) {
			var r = 3 < arguments.length && arguments[3] !== void 0 ? arguments[3] : null;
			return {
				$$typeof: o,
				key: r == null ? null : r === c ? c : "" + r,
				children: e,
				containerInfo: t,
				implementation: n
			};
		}(e, t, null, n);
	}, e.flushSync = function(e) {
		var t = l.T, n = a.p;
		try {
			if (l.T = null, a.p = 2, e) return e();
		} finally {
			l.T = t, a.p = n, a.d.f();
		}
	}, e.preconnect = function(e, t) {
		typeof e == "string" && (t ? (t = t.crossOrigin, t = typeof t == "string" ? t === "use-credentials" ? t : "" : void 0) : t = null, a.d.C(e, t));
	}, e.prefetchDNS = function(e) {
		typeof e == "string" && a.d.D(e);
	}, e.preinit = function(e, t) {
		if (typeof e == "string" && t && typeof t.as == "string") {
			var n = t.as, r = u(n, t.crossOrigin), i = typeof t.integrity == "string" ? t.integrity : void 0, o = typeof t.fetchPriority == "string" ? t.fetchPriority : void 0;
			n === "style" ? a.d.S(e, typeof t.precedence == "string" ? t.precedence : void 0, {
				crossOrigin: r,
				integrity: i,
				fetchPriority: o
			}) : n === "script" && a.d.X(e, {
				crossOrigin: r,
				integrity: i,
				fetchPriority: o,
				nonce: typeof t.nonce == "string" ? t.nonce : void 0
			});
		}
	}, e.preinitModule = function(e, t) {
		if (typeof e == "string") {
			if (typeof t == "object" && t) {
				if (t.as == null || t.as === "script") {
					var n = u(t.as, t.crossOrigin);
					a.d.M(e, {
						crossOrigin: n,
						integrity: typeof t.integrity == "string" ? t.integrity : void 0,
						nonce: typeof t.nonce == "string" ? t.nonce : void 0,
						fetchPriority: typeof t.fetchPriority == "string" ? t.fetchPriority : void 0
					});
				}
			} else t ?? a.d.M(e);
		}
	}, e.preload = function(e, t) {
		if (typeof e == "string" && typeof t == "object" && t && typeof t.as == "string") {
			var n = t.as, r = u(n, t.crossOrigin);
			a.d.L(e, n, {
				crossOrigin: r,
				integrity: typeof t.integrity == "string" ? t.integrity : void 0,
				nonce: typeof t.nonce == "string" ? t.nonce : void 0,
				type: typeof t.type == "string" ? t.type : void 0,
				fetchPriority: typeof t.fetchPriority == "string" ? t.fetchPriority : void 0,
				referrerPolicy: typeof t.referrerPolicy == "string" ? t.referrerPolicy : void 0,
				imageSrcSet: typeof t.imageSrcSet == "string" ? t.imageSrcSet : void 0,
				imageSizes: typeof t.imageSizes == "string" ? t.imageSizes : void 0,
				media: typeof t.media == "string" ? t.media : void 0
			});
		}
	}, e.preloadModule = function(e, t) {
		if (typeof e == "string") {
			if (t) {
				var n = u(t.as, t.crossOrigin);
				a.d.m(e, {
					as: typeof t.as == "string" && t.as !== "script" ? t.as : void 0,
					crossOrigin: n,
					integrity: typeof t.integrity == "string" ? t.integrity : void 0,
					nonce: typeof t.nonce == "string" ? t.nonce : void 0,
					fetchPriority: typeof t.fetchPriority == "string" ? t.fetchPriority : void 0
				});
			} else a.d.m(e);
		}
	}, e.requestFormReset = function(e) {
		a.d.r(e);
	}, e.unstable_batchedUpdates = function(e, t) {
		return e(t);
	}, e.useFormState = function(e, t, n) {
		return l.H.useFormState(e, t, n);
	}, e.useFormStatus = function() {
		return l.H.useHostTransitionStatus();
	}, e.version = "19.3.1";
})), bn = /* @__PURE__ */ e(((e, t) => {
	function n() {
		if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ < "u" && typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE == "function") try {
			__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(n);
		} catch (e) {
			console.error(e);
		}
	}
	n(), t.exports = yn();
})), xn = /* @__PURE__ */ e(((e) => {
	var t = vn(), r = n(), i = bn();
	function a(e) {
		var t = "https://react.dev/errors/" + e;
		if (1 < arguments.length) {
			t += "?args[]=" + encodeURIComponent(arguments[1]);
			for (var n = 2; n < arguments.length; n++) t += "&args[]=" + encodeURIComponent(arguments[n]);
		}
		return "Minified React error #" + e + "; visit " + t + " for the full message or use the non-minified dev environment for full errors and additional helpful warnings.";
	}
	function o(e) {
		for (var t = e, n = t; n && !n.alternate;) (t = n).flags & 4098 && (e = t.return), n = t.return;
		for (; t.return;) t = t.return;
		return t.tag === 3 ? e : null;
	}
	function s(e) {
		if (e.tag === 13) {
			var t = e.memoizedState;
			if (t === null && (e = e.alternate) !== null && (t = e.memoizedState), t !== null) return t.dehydrated;
		}
		return null;
	}
	function c(e) {
		if (e.tag === 31) {
			var t = e.memoizedState;
			if (t === null && (e = e.alternate) !== null && (t = e.memoizedState), t !== null) return t.dehydrated;
		}
		return null;
	}
	function l(e) {
		if (o(e) !== e) throw Error(a(188));
	}
	function u(e) {
		var t = e.alternate;
		if (!t) {
			if ((t = o(e)) === null) throw Error(a(188));
			return t === e ? e : null;
		}
		for (var n = e, r = t;;) {
			var i = n.return;
			if (i === null) break;
			var s = i.alternate;
			if (s === null) {
				if ((r = i.return) !== null) {
					n = r;
					continue;
				}
				break;
			}
			if (i.child === s.child) {
				for (s = i.child; s;) {
					if (s === n) return l(i), e;
					if (s === r) return l(i), t;
					s = s.sibling;
				}
				throw Error(a(188));
			}
			if (n.return !== r.return) n = i, r = s;
			else {
				for (var c = !1, u = i.child; u;) {
					if (u === n) {
						c = !0, n = i, r = s;
						break;
					}
					if (u === r) {
						c = !0, r = i, n = s;
						break;
					}
					u = u.sibling;
				}
				if (!c) {
					for (u = s.child; u;) {
						if (u === n) {
							c = !0, n = s, r = i;
							break;
						}
						if (u === r) {
							c = !0, r = s, n = i;
							break;
						}
						u = u.sibling;
					}
					if (!c) throw Error(a(189));
				}
			}
			if (n.alternate !== r) throw Error(a(190));
		}
		if (n.tag !== 3) throw Error(a(188));
		return n.stateNode.current === n ? e : t;
	}
	function d(e) {
		var t = e.tag;
		if (t === 5 || t === 26 || t === 27 || t === 6) return e;
		for (e = e.child; e !== null;) {
			if ((t = d(e)) !== null) return t;
			e = e.sibling;
		}
		return null;
	}
	function f(e, t, n, r, i, a) {
		for (; e !== null;) {
			if ((e.tag === 5 || e.tag === 27 || e.tag === 6) && n(e, r, i, a) || (e.tag !== 22 || e.memoizedState === null) && (t || e.tag !== 5 && e.tag !== 27) && f(e.child, t, n, r, i, a)) return !0;
			e = e.sibling;
		}
		return !1;
	}
	function p(e) {
		for (e = e.return; e !== null;) {
			if (e.tag === 3 || e.tag === 5 || e.tag === 27) return e;
			e = e.return;
		}
		return null;
	}
	function m(e) {
		var t = !1;
		for (e = e.return; e !== null && (e.tag === 4 && (t = !0), e.tag !== 3 && e.tag !== 5 && e.tag !== 27);) e = e.return;
		return t;
	}
	function h(e) {
		var t = [null, null], n = p(e);
		return n === null || g(t, e, n.child, { foundSelf: !1 }), t;
	}
	function g(e, t, n, r) {
		for (; n !== null;) {
			if (n === t) r.foundSelf = !0;
			else if (n.tag === 5 || n.tag === 27 || n.tag === 6) {
				if (r.foundSelf) return e[1] = n, !0;
				e[0] = n;
			} else if ((n.tag !== 22 || n.memoizedState === null) && g(e, t, n.child, r)) return !0;
			n = n.sibling;
		}
		return !1;
	}
	function _(e) {
		switch (e.tag) {
			case 5:
			case 27:
			case 6: return e.stateNode;
			case 3: return e.stateNode.containerInfo;
			default: throw Error(a(559));
		}
	}
	var v = null, y = null;
	function b(e, t, n) {
		return e === n || e === t && (v = e, !0);
	}
	function x(e, t, n) {
		return e === n ? (y = e, !1) : e === t && (y !== null && (v = e), !0);
	}
	function S(e) {
		if (e === null) return null;
		do
			e = e === null ? null : e.return;
		while (e && e.tag !== 5 && e.tag !== 27 && e.tag !== 3);
		return e || null;
	}
	function C(e, t, n) {
		for (var r = 0, i = e; i; i = n(i)) r++;
		i = 0;
		for (var a = t; a; a = n(a)) i++;
		for (; 0 < r - i;) e = n(e), r--;
		for (; 0 < i - r;) t = n(t), i--;
		for (; r--;) {
			if (e === t || t !== null && e === t.alternate) return e;
			e = n(e), t = n(t);
		}
		return null;
	}
	var w = Object.assign, T = Symbol.for("react.element"), E = Symbol.for("react.transitional.element"), ee = Symbol.for("react.portal"), D = Symbol.for("react.fragment"), te = Symbol.for("react.strict_mode"), O = Symbol.for("react.profiler"), k = Symbol.for("react.consumer"), A = Symbol.for("react.context"), ne = Symbol.for("react.forward_ref"), j = Symbol.for("react.suspense"), re = Symbol.for("react.suspense_list"), ie = Symbol.for("react.memo"), M = Symbol.for("react.lazy"), N = Symbol.for("react.activity"), ae = Symbol.for("react.legacy_hidden"), oe = Symbol.for("react.memo_cache_sentinel"), se = Symbol.for("react.view_transition"), ce = Symbol.for("react.recoverable"), le = Symbol.iterator;
	function ue(e) {
		return typeof e != "object" || !e ? null : typeof (e = le && e[le] || e["@@iterator"]) == "function" ? e : null;
	}
	var de = Symbol.for("react.client.reference");
	function fe(e) {
		if (e == null) return null;
		if (typeof e == "function") return e.$$typeof === de ? null : e.displayName || e.name || null;
		if (typeof e == "string") return e;
		switch (e) {
			case D: return "Fragment";
			case O: return "Profiler";
			case te: return "StrictMode";
			case j: return "Suspense";
			case re: return "SuspenseList";
			case N: return "Activity";
			case se: return "ViewTransition";
		}
		if (typeof e == "object") switch (e.$$typeof) {
			case ee: return "Portal";
			case A: return e.displayName || "Context";
			case k: return (e._context.displayName || "Context") + ".Consumer";
			case ne:
				var t = e.render;
				return e = e.displayName, e ||= (e = t.displayName || t.name || "") === "" ? "ForwardRef" : "ForwardRef(" + e + ")";
			case ie: return (t = e.displayName || null) === null ? fe(e.type) || "Memo" : t;
			case M:
				t = e._payload, e = e._init;
				try {
					return fe(e(t));
				} catch {}
		}
		return null;
	}
	var pe = Array.isArray, P = r.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE, F = i.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE, me = {
		pending: !1,
		data: null,
		method: null,
		action: null
	}, he = [], ge = -1;
	function _e(e) {
		return { current: e };
	}
	function ve(e) {
		0 > ge || (e.current = he[ge], he[ge] = null, ge--);
	}
	function I(e, t) {
		ge++, he[ge] = e.current, e.current = t;
	}
	var ye = _e(null), be = _e(null), xe = _e(null), Se = _e(null);
	function Ce(e, t) {
		switch (I(xe, t), I(be, e), I(ye, null), t.nodeType) {
			case 9:
			case 11:
				e = (e = t.documentElement) && (e = e.namespaceURI) ? ib(e) : 0;
				break;
			default: if (e = t.tagName, t = t.namespaceURI) t = ib(t), e = ab(t, e);
			else switch (e) {
				case "svg":
					e = 1;
					break;
				case "math":
					e = 2;
					break;
				default: e = 0;
			}
		}
		ve(ye), I(ye, e);
	}
	function we() {
		ve(ye), ve(be), ve(xe);
	}
	function Te(e) {
		var t = e.memoizedState;
		t !== null && (_5._currentValue = t.memoizedState, I(Se, e)), t = ye.current;
		var n = ab(t, e.type);
		t !== n && (I(be, e), I(ye, n));
	}
	function Ee(e) {
		be.current === e && (ve(ye), ve(be)), Se.current === e && (ve(Se), _5._currentValue = me);
	}
	var et, tt;
	function nt(e) {
		if (et === void 0) try {
			throw Error();
		} catch (e) {
			var t = e.stack.trim().match(/\n( *(at )?)/);
			et = t && t[1] || "", tt = -1 < e.stack.indexOf("\n    at") ? " (<anonymous>)" : -1 < e.stack.indexOf("@") ? "@unknown:0:0" : "";
		}
		return "\n" + et + e + tt;
	}
	var rt = !1;
	function it(e, t) {
		if (!e || rt) return "";
		rt = !0;
		var n = Error.prepareStackTrace;
		Error.prepareStackTrace = void 0;
		try {
			var r = { DetermineComponentFrameRoot: function() {
				try {
					if (t) {
						var n = function() {
							throw Error();
						};
						if (Object.defineProperty(n.prototype, "props", { set: function() {
							throw Error();
						} }), typeof Reflect == "object" && Reflect.construct) {
							try {
								Reflect.construct(n, []);
							} catch (e) {
								var r = e;
							}
							Reflect.construct(e, [], n);
						} else {
							try {
								n.call();
							} catch (e) {
								r = e;
							}
							n = !1;
							try {
								var i = Object.getOwnPropertyDescriptor(e.prototype, "props");
								Object.defineProperty(e.prototype, "props", {
									configurable: !0,
									set: function() {
										throw Error();
									}
								}), n = !0, new e();
							} finally {
								n && (i === void 0 ? delete e.prototype.props : Object.defineProperty(e.prototype, "props", i));
							}
						}
					} else {
						try {
							throw Error();
						} catch (e) {
							r = e;
						}
						(n = e()) && typeof n.catch == "function" && n.catch(function() {});
					}
				} catch (e) {
					if (e && r && typeof e.stack == "string") return [e.stack, r.stack];
				}
				return [null, null];
			} };
			r.DetermineComponentFrameRoot.displayName = "DetermineComponentFrameRoot";
			var i = Object.getOwnPropertyDescriptor(r.DetermineComponentFrameRoot, "name");
			i && i.configurable && Object.defineProperty(r.DetermineComponentFrameRoot, "name", { value: "DetermineComponentFrameRoot" });
			var a = r.DetermineComponentFrameRoot(), o = a[0], s = a[1];
			if (o && s) {
				var c = o.split("\n"), l = s.split("\n");
				for (i = r = 0; r < c.length && !c[r].includes("DetermineComponentFrameRoot");) r++;
				for (; i < l.length && !l[i].includes("DetermineComponentFrameRoot");) i++;
				if (r === c.length || i === l.length) for (r = c.length - 1, i = l.length - 1; 1 <= r && 0 <= i && c[r] !== l[i];) i--;
				for (; 1 <= r && 0 <= i; r--, i--) if (c[r] !== l[i]) {
					if (r !== 1 || i !== 1) do
						if (r--, i--, 0 > i || c[r] !== l[i]) {
							var u = "\n" + c[r].replace(" at new ", " at ");
							return e.displayName && u.includes("<anonymous>") && (u = u.replace("<anonymous>", e.displayName)), u;
						}
					while (1 <= r && 0 <= i);
					break;
				}
			}
		} finally {
			rt = !1, Error.prepareStackTrace = n;
		}
		return (n = e ? e.displayName || e.name : "") ? nt(n) : "";
	}
	function at(e, t) {
		switch (e.tag) {
			case 26:
			case 27:
			case 5: return nt(e.type);
			case 16: return nt("Lazy");
			case 13: return e.child !== t && t !== null ? nt("Suspense Fallback") : nt("Suspense");
			case 19: return nt("SuspenseList");
			case 0:
			case 15: return it(e.type, !1);
			case 11: return it(e.type.render, !1);
			case 1: return it(e.type, !0);
			case 31: return nt("Activity");
			case 30: return nt("ViewTransition");
			default: return "";
		}
	}
	function L(e) {
		try {
			var t = "", n = null;
			do
				t += at(e, n), n = e, e = e.return;
			while (e);
			return t;
		} catch (e) {
			return "\nError generating stack: " + e.message + "\n" + e.stack;
		}
	}
	var ot = Object.prototype.hasOwnProperty, st = t.unstable_scheduleCallback, ct = t.unstable_cancelCallback, lt = t.unstable_shouldYield, ut = t.unstable_requestPaint, dt = t.unstable_now, ft = t.unstable_getCurrentPriorityLevel, pt = t.unstable_ImmediatePriority, mt = t.unstable_UserBlockingPriority, ht = t.unstable_NormalPriority, gt = t.unstable_LowPriority, _t = t.unstable_IdlePriority, vt = t.log, yt = t.unstable_setDisableYieldValue, bt = null, xt = null;
	function St(e) {
		if (typeof vt == "function" && yt(e), xt && typeof xt.setStrictMode == "function") try {
			xt.setStrictMode(bt, e);
		} catch {}
	}
	var Ct = Math.clz32 ? Math.clz32 : function(e) {
		return (e >>>= 0) == 0 ? 32 : 31 - (wt(e) / R | 0) | 0;
	}, wt = Math.log, R = Math.LN2, Tt = 256, Et = 262144, en = 4194304;
	function tn(e) {
		var t = e & 42;
		if (t !== 0) return t;
		switch (e & -e) {
			case 1: return 1;
			case 2: return 2;
			case 4: return 4;
			case 8: return 8;
			case 16: return 16;
			case 32: return 32;
			case 64: return 64;
			case 128: return 128;
			case 256:
			case 512:
			case 1024:
			case 2048:
			case 4096:
			case 8192:
			case 16384:
			case 32768:
			case 65536:
			case 131072: return e & -e;
			case 262144:
			case 524288:
			case 1048576:
			case 2097152: return e & 3932160;
			case 4194304:
			case 8388608:
			case 16777216:
			case 33554432: return e & 62914560;
			case 67108864: return 67108864;
			case 0x8000000: return 0x8000000;
			case 268435456: return 268435456;
			case 536870912: return 536870912;
			case 0x40000000: return 0;
			default: return e;
		}
	}
	function nn(e, t, n) {
		var r = e.pendingLanes;
		if (r === 0) return 0;
		var i = 0, a = e.suspendedLanes, o = e.pingedLanes;
		e = e.warmLanes;
		var s = r & 0x7ffffff;
		return s === 0 ? (s = r & ~a) === 0 ? o === 0 ? n || (n = r & ~e) !== 0 && (i = tn(n)) : i = tn(o) : i = tn(s) : (r = s & ~a) === 0 ? (o &= s) === 0 ? n || (n = s & ~e) !== 0 && (i = tn(n)) : i = tn(o) : i = tn(r), i === 0 ? 0 : t !== 0 && t !== i && (t & a) === 0 && (a = i & -i, n = t & -t, a >= n || a === 32 && n & 4194048) ? t : i;
	}
	function rn(e, t) {
		return (e.pendingLanes & ~(e.suspendedLanes & ~e.pingedLanes) & t) === 0;
	}
	function an(e, t) {
		t & 8 && (t |= t & 32);
		var n = e.entangledLanes;
		if (n !== 0) for (e = e.entanglements, n &= t; 0 < n;) {
			var r = 31 - Ct(n), i = 1 << r;
			t |= e[r], n &= ~i;
		}
		return t;
	}
	function on(e, t) {
		switch (e) {
			case 1:
			case 2:
			case 4:
			case 8:
			case 64: return t + 250;
			case 16:
			case 32:
			case 128:
			case 256:
			case 512:
			case 1024:
			case 2048:
			case 4096:
			case 8192:
			case 16384:
			case 32768:
			case 65536:
			case 131072:
			case 262144:
			case 524288:
			case 1048576:
			case 2097152: return t + 5e3;
			default: return -1;
		}
	}
	function sn() {
		var e = en;
		return !((en <<= 1) & 62914560) && (en = 4194304), e;
	}
	function cn(e) {
		for (var t = [], n = 0; 31 > n; n++) t.push(e);
		return t;
	}
	function ln(e, t) {
		e.pendingLanes |= t, t !== 268435456 && (e.suspendedLanes = 0, e.pingedLanes = 0, e.warmLanes = 0);
	}
	function un(e, t, n, r, i, a) {
		var o = e.pendingLanes;
		e.pendingLanes = n, e.suspendedLanes = 0, e.pingedLanes = 0, e.warmLanes = 0, e.expiredLanes &= n, e.entangledLanes &= n, e.errorRecoveryDisabledLanes &= n, e.shellSuspendCounter = 0;
		var s = e.entanglements, c = e.expirationTimes, l = e.hiddenUpdates;
		for (n = o & ~n; 0 < n;) {
			var u = 31 - Ct(n), d = 1 << u;
			s[u] = 0, c[u] = -1;
			var f = l[u];
			if (f !== null) for (l[u] = null, u = 0; u < f.length; u++) {
				var p = f[u];
				p !== null && (p.lane &= -536870913);
			}
			n &= ~d;
		}
		r !== 0 && dn(e, r, 0), a !== 0 && i === 0 && e.tag !== 0 && (e.suspendedLanes |= a & ~(o & ~t));
	}
	function dn(e, t, n) {
		e.pendingLanes |= t, e.suspendedLanes &= ~t;
		var r = 31 - Ct(t);
		e.entangledLanes |= t, e.entanglements[r] = e.entanglements[r] | 0x40000000 | n & 261930;
	}
	function fn(e, t) {
		var n = e.entangledLanes |= t;
		for (e = e.entanglements; n;) {
			var r = 31 - Ct(n), i = 1 << r;
			i & t | e[r] & t && (e[r] |= t), n &= ~i;
		}
	}
	function pn(e, t) {
		var n = t & -t;
		return ((n = n & 42 ? 1 : mn(n)) & (e.suspendedLanes | t)) === 0 ? n : 0;
	}
	function mn(e) {
		switch (e) {
			case 2:
				e = 1;
				break;
			case 8:
				e = 4;
				break;
			case 32:
				e = 16;
				break;
			case 256:
			case 512:
			case 1024:
			case 2048:
			case 4096:
			case 8192:
			case 16384:
			case 32768:
			case 65536:
			case 131072:
			case 262144:
			case 524288:
			case 1048576:
			case 2097152:
			case 4194304:
			case 8388608:
			case 16777216:
			case 33554432:
				e = 128;
				break;
			case 268435456:
				e = 0x8000000;
				break;
			default: e = 0;
		}
		return e;
	}
	function hn(e) {
		return e &= -e, 2 < e ? 8 < e ? e & 0x7ffffff ? 32 : 268435456 : 8 : 2;
	}
	function gn() {
		var e = F.p;
		return e === 0 ? (e = window.event) === void 0 ? 32 : a7(e.type) : e;
	}
	function _n(e, t) {
		var n = F.p;
		try {
			return F.p = e, t();
		} finally {
			F.p = n;
		}
	}
	var yn = Math.random().toString(36).slice(2), xn = "__reactFiber$" + yn, Sn = "__reactProps$" + yn, Cn = "__reactContainer$" + yn, wn = "__reactEvents$" + yn, Tn = "__reactListeners$" + yn, En = "__reactHandles$" + yn, er = "__reactResources$" + yn, tr = "__reactMarker$" + yn, nr = "__reactLoad$" + yn;
	function rr(e) {
		delete e[xn], delete e[Sn], delete e[Tn], delete e[En];
	}
	function ir(e) {
		var t;
		if (t = e[xn]) return t;
		for (var n = e.parentNode; n;) {
			if (t = n[Cn] || n[xn]) {
				if (n = t.alternate, t.child !== null || n !== null && n.child !== null) for (e = ax(e); e !== null;) {
					if (n = e[xn]) return n;
					e = ax(e);
				}
				return t;
			}
			e = n, n = e.parentNode;
		}
		return null;
	}
	function ar(e) {
		if (e = e[xn] || e[Cn]) {
			var t = e.tag;
			if (t === 5 || t === 6 || t === 13 || t === 31 || t === 26 || t === 27 || t === 3) return e;
		}
		return null;
	}
	function or(e) {
		var t = e.tag;
		if (t === 5 || t === 26 || t === 27 || t === 6) return e.stateNode;
		throw Error(a(33));
	}
	function sr(e) {
		var t = e[er];
		return t ||= e[er] = {
			hoistableStyles: /* @__PURE__ */ new Map(),
			hoistableScripts: /* @__PURE__ */ new Map()
		};
	}
	function cr(e) {
		e[tr] = !0;
	}
	function lr(e) {
		e[nr] = void 0;
	}
	var ur = /* @__PURE__ */ new Set(), dr = {};
	function fr(e, t) {
		pr(e, t), pr(e + "Capture", t);
	}
	function pr(e, t) {
		for (dr[e] = t, e = 0; e < t.length; e++) ur.add(t[e]);
	}
	var mr = RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"), hr = {}, gr = {};
	function _r(e) {
		return ot.call(gr, e) ? !0 : ot.call(hr, e) ? !1 : mr.test(e) ? gr[e] = !0 : (hr[e] = !0, !1);
	}
	var z = !1;
	function vr() {
		var e = z;
		return z = !1, e;
	}
	function yr(e, t, n) {
		if (_r(t)) {
			if (n === null) e.removeAttribute(t);
			else {
				switch (typeof n) {
					case "undefined":
					case "function":
					case "symbol":
						e.removeAttribute(t);
						return;
					case "boolean":
						var r = t.toLowerCase().slice(0, 5);
						if (r !== "data-" && r !== "aria-") {
							e.removeAttribute(t);
							return;
						}
				}
				e.setAttribute(t, n);
			}
		}
	}
	function br(e, t, n) {
		if (n === null) e.removeAttribute(t);
		else {
			switch (typeof n) {
				case "undefined":
				case "function":
				case "symbol":
				case "boolean":
					e.removeAttribute(t);
					return;
			}
			e.setAttribute(t, n);
		}
	}
	function xr(e, t, n, r) {
		if (r === null) e.removeAttribute(n);
		else {
			switch (typeof r) {
				case "undefined":
				case "function":
				case "symbol":
				case "boolean":
					e.removeAttribute(n);
					return;
			}
			e.setAttributeNS(t, n, r);
		}
	}
	function Sr(e) {
		switch (typeof e) {
			case "bigint":
			case "boolean":
			case "number":
			case "string":
			case "undefined":
			case "object": return e;
			default: return "";
		}
	}
	function Cr(e) {
		var t = e.type;
		return (e = e.nodeName) && e.toLowerCase() === "input" && (t === "checkbox" || t === "radio");
	}
	function wr(e, t, n) {
		var r = Object.getOwnPropertyDescriptor(e.constructor.prototype, t);
		if (!e.hasOwnProperty(t) && r !== void 0 && typeof r.get == "function" && typeof r.set == "function") {
			var i = r.get, a = r.set;
			return Object.defineProperty(e, t, {
				configurable: !0,
				get: function() {
					return i.call(this);
				},
				set: function(e) {
					n = "" + e, a.call(this, e);
				}
			}), Object.defineProperty(e, t, { enumerable: r.enumerable }), {
				getValue: function() {
					return n;
				},
				setValue: function(e) {
					n = "" + e;
				},
				stopTracking: function() {
					e._valueTracker = null, delete e[t];
				}
			};
		}
	}
	function Tr(e) {
		if (!e._valueTracker) {
			var t = Cr(e) ? "checked" : "value";
			e._valueTracker = wr(e, t, "" + e[t]);
		}
	}
	function Er(e) {
		if (!e) return !1;
		var t = e._valueTracker;
		if (!t) return !0;
		var n = t.getValue(), r = "";
		return e && (r = Cr(e) ? e.checked ? "true" : "false" : e.value), (e = r) !== n && (t.setValue(e), !0);
	}
	var ei = /[\n"\\]/g;
	function ti(e) {
		return e.replace(ei, function(e) {
			return "\\" + e.charCodeAt(0).toString(16) + " ";
		});
	}
	function ni(e, t, n, r, i, a, o, s) {
		e.name = "", o != null && typeof o != "function" && typeof o != "symbol" && typeof o != "boolean" ? e.type = o : e.removeAttribute("type"), t == null ? o !== "submit" && o !== "reset" || e.removeAttribute("value") : o === "number" ? (t === 0 && e.value === "" || e.value != t) && (e.value = "" + Sr(t)) : e.value !== "" + Sr(t) && (e.value = "" + Sr(t)), t == null ? n == null ? r != null && e.removeAttribute("value") : ii(e, Sr(n)) : o === "number" && e.value == t ? ii(e, Sr(e.value)) : ii(e, Sr(t)), i == null && a != null && (e.defaultChecked = !!a), i != null && (e.checked = i && typeof i != "function" && typeof i != "symbol"), s != null && typeof s != "function" && typeof s != "symbol" && typeof s != "boolean" ? e.name = "" + Sr(s) : e.removeAttribute("name");
	}
	function ri(e, t, n, r, i, a, o, s) {
		if (a != null && typeof a != "function" && typeof a != "symbol" && typeof a != "boolean" && (e.type = a), t != null || n != null) {
			if (!(a !== "submit" && a !== "reset" || t != null)) {
				Tr(e);
				return;
			}
			n = n == null ? "" : "" + Sr(n), t = t == null ? n : "" + Sr(t), s || t === e.value || (e.value = t), e.defaultValue = t;
		}
		r ??= i, r = typeof r != "function" && typeof r != "symbol" && !!r, e.checked = s ? e.checked : !!r, e.defaultChecked = !!r, o != null && typeof o != "function" && typeof o != "symbol" && typeof o != "boolean" && (e.name = o), Tr(e);
	}
	function ii(e, t) {
		e.defaultValue !== "" + t && (e.defaultValue = "" + t);
	}
	function ai(e, t, n, r) {
		if (e = e.options, t) {
			t = {};
			for (var i = 0; i < n.length; i++) t["$" + n[i]] = !0;
			for (n = 0; n < e.length; n++) i = t.hasOwnProperty("$" + e[n].value), e[n].selected !== i && (e[n].selected = i), i && r && (e[n].defaultSelected = !0);
		} else {
			for (n = "" + Sr(n), t = null, i = 0; i < e.length; i++) {
				if (e[i].value === n) {
					e[i].selected = !0, r && (e[i].defaultSelected = !0);
					return;
				}
				t !== null || e[i].disabled || (t = e[i]);
			}
			t !== null && (t.selected = !0);
		}
	}
	function oi(e, t, n) {
		t != null && ((t = "" + Sr(t)) !== e.value && (e.value = t), n == null) ? e.defaultValue !== t && (e.defaultValue = t) : e.defaultValue = n == null ? "" : "" + Sr(n);
	}
	function si(e, t, n, r) {
		if (t == null) {
			if (r != null) {
				if (n != null) throw Error(a(92));
				if (pe(r)) {
					if (1 < r.length) throw Error(a(93));
					r = r[0];
				}
				n = r;
			}
			t = n ??= "";
		}
		n = Sr(t), e.defaultValue = n, (r = e.textContent) === n && r !== "" && r !== null && (e.value = r), Tr(e);
	}
	function ci(e, t) {
		if (t) {
			var n = e.firstChild;
			if (n && n === e.lastChild && n.nodeType === 3) {
				n.nodeValue = t;
				return;
			}
		}
		e.textContent = t;
	}
	var li = new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));
	function ui(e, t, n) {
		var r = t.indexOf("--") === 0;
		n == null || typeof n == "boolean" || n === "" ? r ? e.setProperty(t, "") : t === "float" ? e.cssFloat = "" : e[t] = "" : r ? e.setProperty(t, n) : typeof n != "number" || n === 0 || li.has(t) ? t === "float" ? e.cssFloat = n : e[t] = ("" + n).trim() : e[t] = n + "px";
	}
	function di(e, t, n) {
		if (t != null && typeof t != "object") throw Error(a(62));
		if (e = e.style, n != null) {
			for (var r in n) !n.hasOwnProperty(r) || t != null && t.hasOwnProperty(r) || (r.indexOf("--") === 0 ? e.setProperty(r, "") : r === "float" ? e.cssFloat = "" : e[r] = "", z = !0);
			for (var i in t) r = t[i], t.hasOwnProperty(i) && n[i] !== r && (ui(e, i, r), z = !0);
		} else for (var o in t) t.hasOwnProperty(o) && ui(e, o, t[o]);
	}
	function fi(e) {
		if (e.indexOf("-") === -1) return !1;
		switch (e) {
			case "annotation-xml":
			case "color-profile":
			case "font-face":
			case "font-face-src":
			case "font-face-uri":
			case "font-face-format":
			case "font-face-name":
			case "missing-glyph": return !1;
			default: return !0;
		}
	}
	var pi = /* @__PURE__ */ new Map([
		["acceptCharset", "accept-charset"],
		["htmlFor", "for"],
		["httpEquiv", "http-equiv"],
		["crossOrigin", "crossorigin"],
		["accentHeight", "accent-height"],
		["alignmentBaseline", "alignment-baseline"],
		["arabicForm", "arabic-form"],
		["baselineShift", "baseline-shift"],
		["capHeight", "cap-height"],
		["clipPath", "clip-path"],
		["clipRule", "clip-rule"],
		["colorInterpolation", "color-interpolation"],
		["colorInterpolationFilters", "color-interpolation-filters"],
		["colorProfile", "color-profile"],
		["colorRendering", "color-rendering"],
		["dominantBaseline", "dominant-baseline"],
		["enableBackground", "enable-background"],
		["fillOpacity", "fill-opacity"],
		["fillRule", "fill-rule"],
		["floodColor", "flood-color"],
		["floodOpacity", "flood-opacity"],
		["fontFamily", "font-family"],
		["fontSize", "font-size"],
		["fontSizeAdjust", "font-size-adjust"],
		["fontStretch", "font-stretch"],
		["fontStyle", "font-style"],
		["fontVariant", "font-variant"],
		["fontWeight", "font-weight"],
		["glyphName", "glyph-name"],
		["glyphOrientationHorizontal", "glyph-orientation-horizontal"],
		["glyphOrientationVertical", "glyph-orientation-vertical"],
		["horizAdvX", "horiz-adv-x"],
		["horizOriginX", "horiz-origin-x"],
		["imageRendering", "image-rendering"],
		["letterSpacing", "letter-spacing"],
		["lightingColor", "lighting-color"],
		["markerEnd", "marker-end"],
		["markerMid", "marker-mid"],
		["markerStart", "marker-start"],
		["maskType", "mask-type"],
		["overlinePosition", "overline-position"],
		["overlineThickness", "overline-thickness"],
		["paintOrder", "paint-order"],
		["panose-1", "panose-1"],
		["pointerEvents", "pointer-events"],
		["renderingIntent", "rendering-intent"],
		["shapeRendering", "shape-rendering"],
		["stopColor", "stop-color"],
		["stopOpacity", "stop-opacity"],
		["strikethroughPosition", "strikethrough-position"],
		["strikethroughThickness", "strikethrough-thickness"],
		["strokeDasharray", "stroke-dasharray"],
		["strokeDashoffset", "stroke-dashoffset"],
		["strokeLinecap", "stroke-linecap"],
		["strokeLinejoin", "stroke-linejoin"],
		["strokeMiterlimit", "stroke-miterlimit"],
		["strokeOpacity", "stroke-opacity"],
		["strokeWidth", "stroke-width"],
		["textAnchor", "text-anchor"],
		["textDecoration", "text-decoration"],
		["textRendering", "text-rendering"],
		["transformOrigin", "transform-origin"],
		["underlinePosition", "underline-position"],
		["underlineThickness", "underline-thickness"],
		["unicodeBidi", "unicode-bidi"],
		["unicodeRange", "unicode-range"],
		["unitsPerEm", "units-per-em"],
		["vAlphabetic", "v-alphabetic"],
		["vHanging", "v-hanging"],
		["vIdeographic", "v-ideographic"],
		["vMathematical", "v-mathematical"],
		["vectorEffect", "vector-effect"],
		["vertAdvY", "vert-adv-y"],
		["vertOriginX", "vert-origin-x"],
		["vertOriginY", "vert-origin-y"],
		["wordSpacing", "word-spacing"],
		["writingMode", "writing-mode"],
		["xmlnsXlink", "xmlns:xlink"],
		["xHeight", "x-height"]
	]), mi = /^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;
	function hi(e) {
		return mi.test("" + e) ? "javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')" : e;
	}
	function gi() {}
	var _i = null;
	function vi(e) {
		return (e = e.target || e.srcElement || window).correspondingUseElement && (e = e.correspondingUseElement), e.nodeType === 3 ? e.parentNode : e;
	}
	var yi = null, bi = null;
	function xi(e) {
		var t = ar(e);
		if (t && (e = t.stateNode)) {
			var n = e[Sn] || null;
			switch (e = t.stateNode, t.type) {
				case "input":
					if (ni(e, n.value, n.defaultValue, n.defaultValue, n.checked, n.defaultChecked, n.type, n.name), t = n.name, n.type === "radio" && t != null) {
						for (n = e; n.parentNode;) n = n.parentNode;
						for (n = n.querySelectorAll("input[name=\"" + ti("" + t) + "\"][type=\"radio\"]"), t = 0; t < n.length; t++) {
							var r = n[t];
							if (r !== e && r.form === e.form) {
								var i = r[Sn] || null;
								if (!i) throw Error(a(90));
								ni(r, i.value, i.defaultValue, i.defaultValue, i.checked, i.defaultChecked, i.type, i.name);
							}
						}
						for (t = 0; t < n.length; t++) (r = n[t]).form === e.form && Er(r);
					}
					break;
				case "textarea":
					oi(e, n.value, n.defaultValue);
					break;
				case "select": (t = n.value) != null && ai(e, !!n.multiple, t, !1);
			}
		}
	}
	var Si = !1;
	function Ci(e, t, n) {
		if (Si) return e(t, n);
		Si = !0;
		try {
			return e(t);
		} finally {
			if (Si = !1, (yi !== null || bi !== null) && (l4(), yi && (t = yi, e = bi, bi = yi = null, xi(t), e))) for (t = 0; t < e.length; t++) xi(e[t]);
		}
	}
	function wi(e, t) {
		var n = e.stateNode;
		if (n === null) return null;
		var r = n[Sn] || null;
		if (r === null) return null;
		switch (n = r[t], t) {
			case "onClick":
			case "onClickCapture":
			case "onDoubleClick":
			case "onDoubleClickCapture":
			case "onMouseDown":
			case "onMouseDownCapture":
			case "onMouseMove":
			case "onMouseMoveCapture":
			case "onMouseUp":
			case "onMouseUpCapture":
			case "onMouseEnter":
				(r = !r.disabled) || (e = e.type, r = e !== "button" && e !== "input" && e !== "select" && e !== "textarea"), e = !r;
				break;
			default: e = !1;
		}
		if (e) return null;
		if (n && typeof n != "function") throw Error(a(231, t, typeof n));
		return n;
	}
	var Ti = typeof window < "u" && window.document !== void 0 && window.document.createElement !== void 0, Ei = !1;
	if (Ti) try {
		var ea = {};
		Object.defineProperty(ea, "passive", { get: function() {
			Ei = !0;
		} }), window.addEventListener("test", ea, ea), window.removeEventListener("test", ea, ea);
	} catch {
		Ei = !1;
	}
	var ta = null, na = null, ra = null;
	function ia() {
		if (ra) return ra;
		var e, t = na, n = t.length, r, i = "value" in ta ? ta.value : ta.textContent, a = i.length;
		for (e = 0; e < n && t[e] === i[e]; e++);
		var o = n - e;
		for (r = 1; r <= o && t[n - r] === i[a - r]; r++);
		return ra = i.slice(e, 1 < r ? 1 - r : void 0);
	}
	function aa(e) {
		var t = e.keyCode;
		return "charCode" in e ? (e = e.charCode) === 0 && t === 13 && (e = 13) : e = t, e === 10 && (e = 13), 32 <= e || e === 13 ? e : 0;
	}
	function oa() {
		return !0;
	}
	function sa() {
		return !1;
	}
	function ca(e) {
		function t(t, n, r, i, a) {
			for (var o in this._reactName = t, this._targetInst = r, this.type = n, this.nativeEvent = i, this.target = a, this.currentTarget = null, e) e.hasOwnProperty(o) && (t = e[o], this[o] = t ? t(i) : i[o]);
			return this.isDefaultPrevented = (i.defaultPrevented == null ? !1 === i.returnValue : i.defaultPrevented) ? oa : sa, this.isPropagationStopped = sa, this;
		}
		return w(t.prototype, {
			preventDefault: function() {
				this.defaultPrevented = !0;
				var e = this.nativeEvent;
				e && (e.preventDefault ? e.preventDefault() : typeof e.returnValue != "unknown" && (e.returnValue = !1), this.isDefaultPrevented = oa);
			},
			stopPropagation: function() {
				var e = this.nativeEvent;
				e && (e.stopPropagation ? e.stopPropagation() : typeof e.cancelBubble != "unknown" && (e.cancelBubble = !0), this.isPropagationStopped = oa);
			},
			persist: function() {},
			isPersistent: oa
		}), t;
	}
	var la = {
		eventPhase: 0,
		bubbles: 0,
		cancelable: 0,
		timeStamp: function(e) {
			return e.timeStamp || Date.now();
		},
		defaultPrevented: 0,
		isTrusted: 0
	}, ua = ca(la), da = w({}, la, {
		view: 0,
		detail: 0
	}), fa = ca(da), pa, ma, ha, ga = w({}, da, {
		screenX: 0,
		screenY: 0,
		clientX: 0,
		clientY: 0,
		pageX: 0,
		pageY: 0,
		ctrlKey: 0,
		shiftKey: 0,
		altKey: 0,
		metaKey: 0,
		getModifierState: eo,
		button: 0,
		buttons: 0,
		relatedTarget: function(e) {
			return e.relatedTarget === void 0 ? e.fromElement === e.srcElement ? e.toElement : e.fromElement : e.relatedTarget;
		},
		movementX: function(e) {
			return "movementX" in e ? e.movementX : (e !== ha && (ha && e.type === "mousemove" ? (pa = e.screenX - ha.screenX, ma = e.screenY - ha.screenY) : ma = pa = 0, ha = e), pa);
		},
		movementY: function(e) {
			return "movementY" in e ? e.movementY : ma;
		}
	}), _a = ca(ga), va = ca(w({}, ga, { dataTransfer: 0 })), ya = ca(w({}, da, { relatedTarget: 0 })), ba = ca(w({}, la, {
		animationName: 0,
		elapsedTime: 0,
		pseudoElement: 0
	})), xa = ca(w({}, la, { clipboardData: function(e) {
		return "clipboardData" in e ? e.clipboardData : window.clipboardData;
	} })), Sa = ca(w({}, la, { data: 0 })), Ca = {
		Esc: "Escape",
		Spacebar: " ",
		Left: "ArrowLeft",
		Up: "ArrowUp",
		Right: "ArrowRight",
		Down: "ArrowDown",
		Del: "Delete",
		Win: "OS",
		Menu: "ContextMenu",
		Apps: "ContextMenu",
		Scroll: "ScrollLock",
		MozPrintableKey: "Unidentified"
	}, wa = {
		8: "Backspace",
		9: "Tab",
		12: "Clear",
		13: "Enter",
		16: "Shift",
		17: "Control",
		18: "Alt",
		19: "Pause",
		20: "CapsLock",
		27: "Escape",
		32: " ",
		33: "PageUp",
		34: "PageDown",
		35: "End",
		36: "Home",
		37: "ArrowLeft",
		38: "ArrowUp",
		39: "ArrowRight",
		40: "ArrowDown",
		45: "Insert",
		46: "Delete",
		112: "F1",
		113: "F2",
		114: "F3",
		115: "F4",
		116: "F5",
		117: "F6",
		118: "F7",
		119: "F8",
		120: "F9",
		121: "F10",
		122: "F11",
		123: "F12",
		144: "NumLock",
		145: "ScrollLock",
		224: "Meta"
	}, Ta = {
		Alt: "altKey",
		Control: "ctrlKey",
		Meta: "metaKey",
		Shift: "shiftKey"
	};
	function Ea(e) {
		var t = this.nativeEvent;
		return t.getModifierState ? t.getModifierState(e) : (e = Ta[e]) ? !!t[e] : !1;
	}
	function eo() {
		return Ea;
	}
	var to = ca(w({}, da, {
		key: function(e) {
			if (e.key) {
				var t = Ca[e.key] || e.key;
				if (t !== "Unidentified") return t;
			}
			return e.type === "keypress" ? (e = aa(e)) === 13 ? "Enter" : String.fromCharCode(e) : e.type === "keydown" || e.type === "keyup" ? wa[e.keyCode] || "Unidentified" : "";
		},
		code: 0,
		location: 0,
		ctrlKey: 0,
		shiftKey: 0,
		altKey: 0,
		metaKey: 0,
		repeat: 0,
		locale: 0,
		getModifierState: eo,
		charCode: function(e) {
			return e.type === "keypress" ? aa(e) : 0;
		},
		keyCode: function(e) {
			return e.type === "keydown" || e.type === "keyup" ? e.keyCode : 0;
		},
		which: function(e) {
			return e.type === "keypress" ? aa(e) : e.type === "keydown" || e.type === "keyup" ? e.keyCode : 0;
		}
	})), no = ca(w({}, ga, {
		pointerId: 0,
		width: 0,
		height: 0,
		pressure: 0,
		tangentialPressure: 0,
		tiltX: 0,
		tiltY: 0,
		twist: 0,
		pointerType: 0,
		isPrimary: 0
	})), ro = ca(w({}, la, { submitter: 0 })), io = ca(w({}, da, {
		touches: 0,
		targetTouches: 0,
		changedTouches: 0,
		altKey: 0,
		metaKey: 0,
		ctrlKey: 0,
		shiftKey: 0,
		getModifierState: eo
	})), ao = ca(w({}, la, {
		propertyName: 0,
		elapsedTime: 0,
		pseudoElement: 0
	})), oo = ca(w({}, ga, {
		deltaX: function(e) {
			return "deltaX" in e ? e.deltaX : "wheelDeltaX" in e ? -e.wheelDeltaX : 0;
		},
		deltaY: function(e) {
			return "deltaY" in e ? e.deltaY : "wheelDeltaY" in e ? -e.wheelDeltaY : "wheelDelta" in e ? -e.wheelDelta : 0;
		},
		deltaZ: 0,
		deltaMode: 0
	})), so = ca(w({}, la, {
		newState: 0,
		oldState: 0,
		source: 0
	})), co = [
		9,
		13,
		27,
		32
	], lo = Ti && "CompositionEvent" in window, uo = null;
	Ti && "documentMode" in document && (uo = document.documentMode);
	var fo = Ti && "TextEvent" in window && !uo, po = Ti && (!lo || uo && 8 < uo && 11 >= uo), mo = " ", ho = !1;
	function go(e, t) {
		switch (e) {
			case "keyup": return co.indexOf(t.keyCode) !== -1;
			case "keydown": return t.keyCode !== 229;
			case "keypress":
			case "mousedown":
			case "focusout": return !0;
			default: return !1;
		}
	}
	function _o(e) {
		return typeof (e = e.detail) == "object" && "data" in e ? e.data : null;
	}
	var vo = !1;
	function yo(e, t) {
		switch (e) {
			case "compositionend": return _o(t);
			case "keypress": return t.which === 32 ? (ho = !0, mo) : null;
			case "textInput": return (e = t.data) === mo && ho ? null : e;
			default: return null;
		}
	}
	function bo(e, t) {
		if (vo) return e === "compositionend" || !lo && go(e, t) ? (e = ia(), ra = na = ta = null, vo = !1, e) : null;
		switch (e) {
			case "paste": return null;
			case "keypress":
				if (!(t.ctrlKey || t.altKey || t.metaKey) || t.ctrlKey && t.altKey) {
					if (t.char && 1 < t.char.length) return t.char;
					if (t.which) return String.fromCharCode(t.which);
				}
				return null;
			case "compositionend": return po && t.locale !== "ko" ? null : t.data;
			default: return null;
		}
	}
	var xo = {
		color: !0,
		date: !0,
		datetime: !0,
		"datetime-local": !0,
		email: !0,
		month: !0,
		number: !0,
		password: !0,
		range: !0,
		search: !0,
		tel: !0,
		text: !0,
		time: !0,
		url: !0,
		week: !0
	};
	function So(e) {
		var t = e && e.nodeName && e.nodeName.toLowerCase();
		return t === "input" ? !!xo[e.type] : t === "textarea";
	}
	function Co(e, t, n, r) {
		yi ? bi ? bi.push(r) : bi = [r] : yi = r, t = h6(t, "onChange"), 0 < t.length && (n = new ua("onChange", "change", null, n, r), e.push({
			event: n,
			listeners: t
		}));
	}
	var wo = null, To = null;
	function Eo(e) {
		c6(e, 0);
	}
	function es(e) {
		if (Er(or(e))) return e;
	}
	function ts(e, t) {
		if (e === "change") return t;
	}
	var ns = !1;
	if (Ti) {
		var rs;
		if (Ti) {
			var is = "oninput" in document;
			if (!is) {
				var as = document.createElement("div");
				as.setAttribute("oninput", "return;"), is = typeof as.oninput == "function";
			}
			rs = is;
		} else rs = !1;
		ns = rs && (!document.documentMode || 9 < document.documentMode);
	}
	function os() {
		wo && (wo.detachEvent("onpropertychange", ss), To = wo = null);
	}
	function ss(e) {
		if (e.propertyName === "value" && es(To)) {
			var t = [];
			Co(t, To, e, vi(e)), Ci(Eo, t);
		}
	}
	function cs(e, t, n) {
		e === "focusin" ? (os(), wo = t, To = n, wo.attachEvent("onpropertychange", ss)) : e === "focusout" && os();
	}
	function ls(e) {
		if (e === "selectionchange" || e === "keyup" || e === "keydown") return es(To);
	}
	function us(e, t) {
		if (e === "click") return es(t);
	}
	function ds(e, t) {
		if (e === "input" || e === "change") return es(t);
	}
	var fs = typeof Object.is == "function" ? Object.is : function(e, t) {
		return e === t && (e !== 0 || 1 / e == 1 / t) || e !== e && t !== t;
	};
	function ps(e, t) {
		if (fs(e, t)) return !0;
		if (typeof e != "object" || !e || typeof t != "object" || !t) return !1;
		var n = Object.keys(e), r = Object.keys(t);
		if (n.length !== r.length) return !1;
		for (r = 0; r < n.length; r++) {
			var i = n[r];
			if (!ot.call(t, i) || !fs(e[i], t[i])) return !1;
		}
		return !0;
	}
	function ms(e) {
		if ((e ||= typeof document < "u" ? document : void 0) === void 0) return null;
		try {
			return e.activeElement || e.body;
		} catch {
			return e.body;
		}
	}
	function hs(e) {
		for (; e && e.firstChild;) e = e.firstChild;
		return e;
	}
	function gs(e, t) {
		var n = hs(e);
		e = 0;
		for (var r; n;) {
			if (n.nodeType === 3) {
				if (r = e + n.textContent.length, e <= t && r >= t) return {
					node: n,
					offset: t - e
				};
				e = r;
			}
			e: {
				for (; n;) {
					if (n.nextSibling) {
						n = n.nextSibling;
						break e;
					}
					n = n.parentNode;
				}
				n = void 0;
			}
			n = hs(n);
		}
	}
	function _s(e, t) {
		return e && t ? e === t ? !0 : e && e.nodeType === 3 ? !1 : t && t.nodeType === 3 ? _s(e, t.parentNode) : "contains" in e ? e.contains(t) : e.compareDocumentPosition ? !!(e.compareDocumentPosition(t) & 16) : !1 : !1;
	}
	function vs(e) {
		e = e != null && e.ownerDocument != null && e.ownerDocument.defaultView != null ? e.ownerDocument.defaultView : window;
		for (var t = ms(e.document); t instanceof e.HTMLIFrameElement;) {
			try {
				var n = typeof t.contentWindow.location.href == "string";
			} catch {
				n = !1;
			}
			if (n) e = t.contentWindow;
			else break;
			t = ms(e.document);
		}
		return t;
	}
	function ys(e) {
		var t = e && e.nodeName && e.nodeName.toLowerCase();
		return t && (t === "input" && (e.type === "text" || e.type === "search" || e.type === "tel" || e.type === "url" || e.type === "password") || t === "textarea" || e.contentEditable === "true");
	}
	var bs = Ti && "documentMode" in document && 11 >= document.documentMode, xs = null, Ss = null, Cs = null, ws = !1;
	function Ts(e, t, n) {
		var r = n.window === n ? n.document : n.nodeType === 9 ? n : n.ownerDocument;
		ws || xs == null || xs !== ms(r) || (r = xs, "selectionStart" in r && ys(r) ? r = {
			start: r.selectionStart,
			end: r.selectionEnd
		} : (r = (r.ownerDocument && r.ownerDocument.defaultView || window).getSelection(), r = {
			anchorNode: r.anchorNode,
			anchorOffset: r.anchorOffset,
			focusNode: r.focusNode,
			focusOffset: r.focusOffset
		}), Cs && ps(Cs, r) || (Cs = r, r = h6(Ss, "onSelect"), 0 < r.length && (t = new ua("onSelect", "select", null, t, n), e.push({
			event: t,
			listeners: r
		}), t.target = xs)));
	}
	function Es(e, t) {
		var n = {};
		return n[e.toLowerCase()] = t.toLowerCase(), n["Webkit" + e] = "webkit" + t, n["Moz" + e] = "moz" + t, n;
	}
	var ec = {
		animationend: Es("Animation", "AnimationEnd"),
		animationiteration: Es("Animation", "AnimationIteration"),
		animationstart: Es("Animation", "AnimationStart"),
		transitionrun: Es("Transition", "TransitionRun"),
		transitionstart: Es("Transition", "TransitionStart"),
		transitioncancel: Es("Transition", "TransitionCancel"),
		transitionend: Es("Transition", "TransitionEnd")
	}, tc = {}, nc = {};
	Ti && (nc = document.createElement("div").style, "AnimationEvent" in window || (delete ec.animationend.animation, delete ec.animationiteration.animation, delete ec.animationstart.animation), "TransitionEvent" in window || delete ec.transitionend.transition);
	function rc(e) {
		if (tc[e]) return tc[e];
		if (!ec[e]) return e;
		var t = ec[e], n;
		for (n in t) if (t.hasOwnProperty(n) && n in nc) return tc[e] = t[n];
		return e;
	}
	var ic = rc("animationend"), ac = rc("animationiteration"), oc = rc("animationstart"), sc = rc("transitionrun"), cc = rc("transitionstart"), lc = rc("transitioncancel"), uc = rc("transitionend"), dc = /* @__PURE__ */ new Map(), fc = "abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error fullscreenChange fullscreenError gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");
	fc.push("scrollEnd");
	function pc(e, t) {
		dc.set(e, t), fr(t, [e]);
	}
	var mc = 0;
	function hc(e, t) {
		if (e.name != null && e.name !== "auto") return e.name;
		if (t.autoName !== null) return t.autoName;
		e = _2.identifierPrefix;
		var n = mc++;
		return e = "_" + e + "t_" + n.toString(32) + "_", t.autoName = e;
	}
	function gc(e) {
		if (e == null || typeof e == "string") return e;
		var t = null, n = T2;
		if (n !== null) for (var r = 0; r < n.length; r++) {
			var i = e[n[r]];
			if (i != null) {
				if (i === "none") return "none";
				t = t == null ? i : t + (" " + i);
			}
		}
		return t ?? e.default;
	}
	function _c(e, t) {
		return e = gc(e), (t = gc(t)) == null ? e === "auto" ? null : e : t === "auto" ? null : t;
	}
	var vc = typeof reportError == "function" ? reportError : function(e) {
		if (typeof window == "object" && typeof window.ErrorEvent == "function") {
			var t = new window.ErrorEvent("error", {
				bubbles: !0,
				cancelable: !0,
				message: typeof e == "object" && e && typeof e.message == "string" ? String(e.message) : String(e),
				error: e
			});
			if (!window.dispatchEvent(t)) return;
		} else if (typeof process == "object" && typeof process.emit == "function") {
			process.emit("uncaughtException", e);
			return;
		}
		console.error(e);
	}, yc = [], bc = 0, xc = 0;
	function Sc() {
		for (var e = bc, t = xc = bc = 0; t < e;) {
			var n = yc[t];
			yc[t++] = null;
			var r = yc[t];
			yc[t++] = null;
			var i = yc[t];
			yc[t++] = null;
			var a = yc[t];
			if (yc[t++] = null, r !== null && i !== null) {
				var o = r.pending;
				o === null ? i.next = i : (i.next = o.next, o.next = i), r.pending = i;
			}
			a !== 0 && Ec(n, i, a);
		}
	}
	function Cc(e, t, n, r) {
		yc[bc++] = e, yc[bc++] = t, yc[bc++] = n, yc[bc++] = r, xc |= r, e.lanes |= r, (e = e.alternate) !== null && (e.lanes |= r);
	}
	function wc(e, t, n, r) {
		return Cc(e, t, n, r), el(e);
	}
	function Tc(e, t) {
		return Cc(e, null, null, t), el(e);
	}
	function Ec(e, t, n) {
		e.lanes |= n;
		var r = e.alternate;
		r !== null && (r.lanes |= n);
		for (var i = !1, a = e.return; a !== null;) a.childLanes |= n, (r = a.alternate) !== null && (r.childLanes |= n), a.tag === 22 && ((e = a.stateNode) === null || e._visibility & 1 || (i = !0)), e = a, a = a.return;
		return e.tag === 3 ? (a = e.stateNode, i && t !== null && (i = 31 - Ct(n), e = a.hiddenUpdates, (r = e[i]) === null ? e[i] = [t] : r.push(t), t.lane = n | 536870912), a) : null;
	}
	function el(e) {
		if (50 < E2) throw E2 = 0, e4 = null, Error(a(185));
		for (var t = e.return; t !== null;) e = t, t = e.return;
		return e.tag === 3 ? e.stateNode : null;
	}
	var tl = {};
	function nl(e, t, n, r) {
		this.tag = e, this.key = n, this.sibling = this.child = this.return = this.stateNode = this.type = this.elementType = null, this.index = 0, this.refCleanup = this.ref = null, this.pendingProps = t, this.dependencies = this.memoizedState = this.updateQueue = this.memoizedProps = null, this.mode = r, this.subtreeFlags = this.flags = 0, this.deletions = null, this.childLanes = this.lanes = 0, this.alternate = null;
	}
	function rl(e, t, n, r) {
		return new nl(e, t, n, r);
	}
	function il(e) {
		return !(!(e = e.prototype) || !e.isReactComponent);
	}
	function al(e, t) {
		var n = e.alternate;
		return n === null ? (n = rl(e.tag, t, e.key, e.mode), n.elementType = e.elementType, n.type = e.type, n.stateNode = e.stateNode, n.alternate = e, e.alternate = n) : (n.pendingProps = t, n.type = e.type, n.flags = 0, n.subtreeFlags = 0, n.deletions = null), n.flags = e.flags & 0x47f00000, n.childLanes = e.childLanes, n.lanes = e.lanes, n.child = e.child, n.memoizedProps = e.memoizedProps, n.memoizedState = e.memoizedState, n.updateQueue = e.updateQueue, t = e.dependencies, n.dependencies = t === null ? null : {
			lanes: t.lanes,
			firstContext: t.firstContext
		}, n.sibling = e.sibling, n.index = e.index, n.ref = e.ref, n.refCleanup = e.refCleanup, n;
	}
	function ol(e, t) {
		e.flags &= 0x47f00002;
		var n = e.alternate;
		return n === null ? (e.childLanes = 0, e.lanes = t, e.child = null, e.subtreeFlags = 0, e.memoizedProps = null, e.memoizedState = null, e.updateQueue = null, e.dependencies = null, e.stateNode = null) : (e.childLanes = n.childLanes, e.lanes = n.lanes, e.child = n.child, e.subtreeFlags = 0, e.deletions = null, e.memoizedProps = n.memoizedProps, e.memoizedState = n.memoizedState, e.updateQueue = n.updateQueue, e.type = n.type, t = n.dependencies, e.dependencies = t === null ? null : {
			lanes: t.lanes,
			firstContext: t.firstContext
		}), e;
	}
	function sl(e, t, n, r, i, o) {
		var s = 0;
		if (typeof (r = e) == "function") il(r) && (s = 1);
		else if (typeof r == "string") s = r5(e, n, ye.current) ? 26 : e === "html" || e === "head" || e === "body" ? 27 : 5;
		else e: switch (r) {
			case N: return e = rl(31, n, t, i), e.elementType = N, e.lanes = o, e;
			case D: return cl(n.children, i, o, t);
			case te:
				s = 8, i |= 24;
				break;
			case O: return e = rl(12, n, t, i | 2), e.elementType = O, e.lanes = o, e;
			case j: return e = rl(13, n, t, i), e.elementType = j, e.lanes = o, e;
			case re: return e = rl(19, n, t, i), e.elementType = re, e.lanes = o, e;
			case ae:
			case se: return e = i | 32, e = rl(30, n, t, e), e.elementType = se, e.lanes = o, e.stateNode = {
				autoName: null,
				paired: null,
				clones: null,
				ref: null
			}, e;
			default:
				if (typeof r == "object" && r) switch (r.$$typeof) {
					case A:
						s = 10;
						break e;
					case k:
						s = 9;
						break e;
					case ne:
						s = 11;
						break e;
					case ie:
						s = 14;
						break e;
					case M:
						s = 16, r = null;
						break e;
				}
				s = 29, n = Error(a(130, e === null ? "null" : typeof e, "")), r = null;
		}
		return t = rl(s, n, t, i), t.elementType = e, t.type = r, t.lanes = o, t;
	}
	function cl(e, t, n, r) {
		return e = rl(7, e, r, t), e.lanes = n, e;
	}
	function ll(e, t, n) {
		return e = rl(6, e, null, t), e.lanes = n, e;
	}
	function ul(e) {
		var t = rl(18, null, null, 0);
		return t.stateNode = e, t;
	}
	function dl(e, t, n) {
		return t = rl(4, e.children === null ? [] : e.children, e.key, t), t.lanes = n, t.stateNode = {
			containerInfo: e.containerInfo,
			pendingChildren: null,
			implementation: e.implementation
		}, t;
	}
	var fl = /* @__PURE__ */ new WeakMap();
	function pl(e, t) {
		if (typeof e == "object" && e) {
			var n = fl.get(e);
			return n === void 0 ? (t = {
				value: e,
				source: t,
				stack: L(t)
			}, fl.set(e, t), t) : n;
		}
		return {
			value: e,
			source: t,
			stack: L(t)
		};
	}
	var ml = [], hl = 0, gl = null, _l = 0, vl = [], yl = 0, bl = null, xl = 1, Sl = "";
	function Cl(e, t) {
		ml[hl++] = _l, ml[hl++] = gl, gl = e, _l = t;
	}
	function wl(e, t, n) {
		vl[yl++] = xl, vl[yl++] = Sl, vl[yl++] = bl, bl = e;
		var r = xl;
		e = Sl;
		var i = 32 - Ct(r) - 1;
		r &= ~(1 << i), n += 1;
		var a = 32 - Ct(t) + i;
		if (30 < a) {
			var o = i - i % 5;
			a = (r & (1 << o) - 1).toString(32), r >>= o, i -= o, xl = 1 << 32 - Ct(t) + i | n << i | r, Sl = a + e;
		} else xl = 1 << a | n << i | r, Sl = e;
	}
	function Tl(e) {
		e.return !== null && (Cl(e, 1), wl(e, 1, 0));
	}
	function El(e) {
		for (; e === gl;) gl = ml[--hl], ml[hl] = null, _l = ml[--hl], ml[hl] = null;
		for (; e === bl;) bl = vl[--yl], vl[yl] = null, Sl = vl[--yl], vl[yl] = null, xl = vl[--yl], vl[yl] = null;
	}
	function eu(e, t) {
		vl[yl++] = xl, vl[yl++] = Sl, vl[yl++] = bl, xl = t.id, Sl = t.overflow, bl = e;
	}
	var tu = null, B = null, V = !1, nu = null, ru = !1, iu = Error(a(519));
	function au(e) {
		throw du(pl(Error(a(418, 1 < arguments.length && arguments[1] !== void 0 && arguments[1] ? "text" : "HTML", "")), e)), iu;
	}
	function ou(e) {
		var t = e.stateNode, n = e.type, r = e.memoizedProps;
		switch (t[xn] = e, t[Sn] = r, n) {
			case "dialog":
				Q("cancel", t), Q("close", t);
				break;
			case "iframe":
			case "object":
			case "embed":
				Q("load", t);
				break;
			case "video":
			case "audio":
				for (n = 0; n < o6.length; n++) Q(o6[n], t);
				break;
			case "source":
				Q("error", t);
				break;
			case "img":
			case "image":
			case "link":
				Q("error", t), Q("load", t);
				break;
			case "details":
				Q("toggle", t);
				break;
			case "input":
				Q("invalid", t), ri(t, r.value, r.defaultValue, r.checked, r.defaultChecked, r.type, r.name, !0);
				break;
			case "select":
				Q("invalid", t);
				break;
			case "textarea": Q("invalid", t), si(t, r.value, r.defaultValue, r.children);
		}
		typeof (n = r.children) != "string" && typeof n != "number" && typeof n != "bigint" || t.textContent === "" + n || !0 === r.suppressHydrationWarning || x6(t.textContent, n) ? (r.popover != null && (Q("beforetoggle", t), Q("toggle", t)), r.onScroll != null && Q("scroll", t), r.onScrollEnd != null && Q("scrollend", t), r.onClick != null && (t.onclick = gi), t = !0) : t = !1, t || au(e, !0);
	}
	function su(e) {
		for (tu = e.return; tu;) switch (tu.tag) {
			case 5:
			case 31:
			case 13:
				ru = !1;
				return;
			case 27:
			case 3:
				ru = !0;
				return;
			default: tu = tu.return;
		}
	}
	function cu(e) {
		if (e !== tu) return !1;
		if (!V) return su(e), V = !0, !1;
		var t = e.tag, n;
		if ((n = t !== 3 && t !== 27) && ((n = t === 5) && (n = e.type, n = n === "form" || n === "button" || sb(e.type, e.memoizedProps)), n = !n), n && B && au(e), su(e), t === 13) {
			if (e = e.memoizedState, !(e = e === null ? null : e.dehydrated)) throw Error(a(317));
			B = ix(e);
		} else if (t === 31) {
			if (e = e.memoizedState, !(e = e === null ? null : e.dehydrated)) throw Error(a(317));
			B = ix(e);
		} else t === 27 ? (t = B, hb(e.type) ? (e = rx, rx = null, B = e) : B = t) : B = tu ? nx(e.stateNode.nextSibling) : null;
		return !0;
	}
	function lu() {
		B = tu = null, V = !1;
	}
	function uu() {
		var e = nu;
		return e !== null && (l2 === null ? l2 = e : l2.push.apply(l2, e), nu = null), e;
	}
	function du(e) {
		nu === null ? nu = [e] : nu.push(e);
	}
	var fu = _e(null), pu = null, mu = null;
	function hu(e, t, n) {
		I(fu, t._currentValue), t._currentValue = n;
	}
	function gu(e) {
		e._currentValue = fu.current, ve(fu);
	}
	function _u(e, t, n) {
		for (; e !== null;) {
			var r = e.alternate;
			if ((e.childLanes & t) === t ? r !== null && (r.childLanes & t) !== t && (r.childLanes |= t) : (e.childLanes |= t, r !== null && (r.childLanes |= t)), e === n) break;
			e = e.return;
		}
	}
	function vu(e, t, n, r) {
		var i = e.child;
		for (i !== null && (i.return = e); i !== null;) {
			var o = i.dependencies;
			if (o !== null) {
				var s = i.child;
				o = o.firstContext;
				e: for (; o !== null;) {
					var c = o;
					o = i;
					for (var l = 0; l < t.length; l++) if (c.context === t[l]) {
						o.lanes |= n, (c = o.alternate) !== null && (c.lanes |= n), _u(o.return, n, e), r || (s = null);
						break e;
					}
					o = c.next;
				}
			} else if (i.tag === 18) {
				if ((s = i.return) === null) throw Error(a(341));
				s.lanes |= n, (o = s.alternate) !== null && (o.lanes |= n), _u(s, n, e), s = null;
			} else i.tag === 13 && i.memoizedState !== null && i.memoizedState.dehydrated === null ? (i.lanes |= n, (s = i.alternate) !== null && (s.lanes |= n), _u(i.return, n, e), s = i.child, s = s === null ? null : s.sibling) : s = i.child;
			if (s !== null) s.return = i;
			else for (s = i; s !== null;) {
				if (s === e) {
					s = null;
					break;
				}
				if ((i = s.sibling) !== null) {
					i.return = s.return, s = i;
					break;
				}
				s = s.return;
			}
			i = s;
		}
	}
	function yu(e, t, n, r) {
		e = null;
		for (var i = t, o = !1; i !== null;) {
			if (!o) {
				if (i.flags & 524288) o = !0;
				else if (i.flags & 262144) break;
			}
			if (i.tag === 10) {
				var s = i.alternate;
				if (s === null) throw Error(a(387));
				if ((s = s.memoizedProps) !== null) {
					var c = i.type;
					fs(i.pendingProps.value, s.value) || (e === null ? e = [c] : e.push(c));
				}
			} else if (i === Se.current) {
				if ((s = i.alternate) === null) throw Error(a(387));
				s.memoizedState.memoizedState !== i.memoizedState.memoizedState && (e === null ? e = [_5] : e.push(_5));
			}
			i = i.return;
		}
		return e !== null && vu(t, e, n, r), t.flags |= 262144, e !== null;
	}
	function bu(e) {
		for (e = e.firstContext; e !== null;) {
			if (!fs(e.context._currentValue, e.memoizedValue)) return !0;
			e = e.next;
		}
		return !1;
	}
	function xu(e) {
		pu = e, mu = null, (e = e.dependencies) !== null && (e.firstContext = null);
	}
	function Su(e) {
		return wu(pu, e);
	}
	function Cu(e, t) {
		return pu === null && xu(e), wu(e, t);
	}
	function wu(e, t) {
		var n = t._currentValue;
		if (t = {
			context: t,
			memoizedValue: n,
			next: null
		}, mu === null) {
			if (e === null) throw Error(a(308));
			mu = t, e.dependencies = {
				lanes: 0,
				firstContext: t
			}, e.flags |= 524288;
		} else mu = mu.next = t;
		return n;
	}
	var Tu = typeof AbortController < "u" ? AbortController : function() {
		var e = [], t = this.signal = {
			aborted: !1,
			addEventListener: function(t, n) {
				e.push(n);
			}
		};
		this.abort = function() {
			t.aborted = !0, e.forEach(function(e) {
				return e();
			});
		};
	}, Eu = t.unstable_scheduleCallback, ed = t.unstable_NormalPriority, td = {
		$$typeof: A,
		Consumer: null,
		Provider: null,
		_currentValue: null,
		_currentValue2: null,
		_threadCount: 0
	};
	function nd() {
		return {
			controller: new Tu(),
			data: /* @__PURE__ */ new Map(),
			refCount: 0
		};
	}
	function rd(e) {
		e.refCount--, e.refCount === 0 && Eu(ed, function() {
			e.controller.abort();
		});
	}
	function id(e, t) {
		if (e.pendingLanes & 4194048) {
			var n = e.transitionTypes;
			for (n === null && (n = e.transitionTypes = []), e = 0; e < t.length; e++) {
				var r = t[e];
				n.indexOf(r) === -1 && n.push(r);
			}
		}
	}
	var ad = null, od = null, sd = 0, cd = 0, ld = null;
	function ud(e, t) {
		if (od === null) {
			var n = od = [];
			sd = 0, cd = t6(), ld = {
				status: "pending",
				value: void 0,
				then: function(e) {
					n.push(e);
				}
			};
		}
		return sd++, t.then(dd, dd), t;
	}
	function dd() {
		if (--sd === 0 && (ad = null, od !== null)) {
			ld !== null && (ld.status = "fulfilled");
			var e = od;
			od = null, cd = 0, ld = null;
			for (var t = 0; t < e.length; t++) (0, e[t])();
		}
	}
	function fd(e, t) {
		var n = [], r = {
			status: "pending",
			value: null,
			reason: null,
			then: function(e) {
				n.push(e);
			}
		};
		return e.then(function() {
			r.status = "fulfilled", r.value = t;
			for (var e = 0; e < n.length; e++) (0, n[e])(t);
		}, function(e) {
			for (r.status = "rejected", r.reason = e, e = 0; e < n.length; e++) (0, n[e])(void 0);
		}), r;
	}
	var pd = P.S;
	P.S = function(e, t) {
		if (f2 = dt(), typeof t == "object" && t && typeof t.then == "function" && ud(e, t), ad !== null) for (var n = h3; n !== null;) id(n, ad), n = n.next;
		if ((n = e.types) !== null) {
			for (var r = h3; r !== null;) id(r, n), r = r.next;
			if (cd !== 0) {
				(r = ad) === null && (r = ad = []);
				for (var i = 0; i < n.length; i++) {
					var a = n[i];
					r.indexOf(a) === -1 && r.push(a);
				}
			}
		}
		pd !== null && pd(e, t);
	};
	var md = _e(null);
	function hd() {
		var e = md.current;
		return e === null ? q.pooledCache : e;
	}
	function gd(e, t) {
		t === null ? I(md, md.current) : I(md, t.pool);
	}
	function _d() {
		var e = hd();
		return e === null ? null : {
			parent: td._currentValue,
			pool: e
		};
	}
	var vd = Error(a(460)), yd = Error(a(474)), bd = Error(a(542)), xd = { then: function() {} };
	function Sd(e) {
		return (e = e.status) === "fulfilled" || e === "rejected";
	}
	function Cd(e, t, n) {
		switch ((n = e[n]) === void 0 ? e.push(t) : n !== t && (t.then(gi, gi), t = n), t.status) {
			case "fulfilled": return t.value;
			case "rejected": throw e = t.reason, ef(e), e === void 0 && !("reason" in t) ? Error(a(600)) : e;
			default:
				if (typeof t.status == "string") t.then(gi, gi);
				else {
					if ((e = q) !== null && 100 < e.shellSuspendCounter) throw Error(a(482));
					e = t, e.status = "pending", e.then(function(e) {
						if (t.status === "pending") {
							var n = t;
							n.status = "fulfilled", n.value = e;
						}
					}, function(e) {
						if (t.status === "pending") {
							var n = t;
							n.status = "rejected", n.reason = e;
						}
					});
				}
				switch (t.status) {
					case "fulfilled": return t.value;
					case "rejected": throw e = t.reason, ef(e), e;
				}
				throw Td = t, vd;
		}
	}
	function wd(e) {
		try {
			return (0, e._init)(e._payload);
		} catch (e) {
			throw typeof e == "object" && e && typeof e.then == "function" ? (Td = e, vd) : e;
		}
	}
	var Td = null;
	function Ed() {
		if (Td === null) throw Error(a(459));
		var e = Td;
		return Td = null, e;
	}
	function ef(e) {
		if (e === vd || e === bd) throw Error(a(483));
	}
	var tf = null, nf = 0;
	function rf(e) {
		var t = nf;
		return nf += 1, tf === null && (tf = []), Cd(tf, e, t);
	}
	function af(e, t) {
		t = t.props.ref, e.ref = t === void 0 ? null : t;
	}
	function of(e, t) {
		throw t.$$typeof === T ? Error(a(525)) : (e = Object.prototype.toString.call(t), Error(a(31, e === "[object Object]" ? "object with keys {" + Object.keys(t).join(", ") + "}" : e)));
	}
	function sf(e) {
		function t(t, n) {
			if (e) {
				var r = t.deletions;
				r === null ? (t.deletions = [n], t.flags |= 16) : r.push(n);
			}
		}
		function n(n, r) {
			if (!e) return null;
			for (; r !== null;) t(n, r), r = r.sibling;
			return null;
		}
		function r(e) {
			for (var t = /* @__PURE__ */ new Map(); e !== null;) e.key === null ? t.set(e.index, e) : t.set(e.key, e), e = e.sibling;
			return t;
		}
		function i(e, t) {
			return e = al(e, t), e.index = 0, e.sibling = null, e;
		}
		function o(t, n, r) {
			return t.index = r, e ? (r = t.alternate) === null ? (t.flags |= 0x8000002, n) : (r = r.index) < n ? (t.flags |= 2, n) : r : (t.flags |= 1048576, n);
		}
		function s(t) {
			return e && t.alternate === null && (t.flags |= 0x8000002), t;
		}
		function c(e, t, n, r) {
			return t === null || t.tag !== 6 ? (t = ll(n, e.mode, r), t.return = e, t) : (t = i(t, n), t.return = e, t);
		}
		function l(e, t, n, r) {
			var a = n.type;
			return a === D ? (e = d(e, t, n.props.children, r, n.key), af(e, n), e) : t !== null && (t.elementType === a || typeof a == "object" && a && a.$$typeof === M && wd(a) === t.type) ? (t = i(t, n.props), af(t, n), t.return = e, t) : (t = sl(n.type, n.key, n.props, null, e.mode, r), af(t, n), t.return = e, t);
		}
		function u(e, t, n, r) {
			return t === null || t.tag !== 4 || t.stateNode.containerInfo !== n.containerInfo || t.stateNode.implementation !== n.implementation ? (t = dl(n, e.mode, r), t.return = e, t) : (t = i(t, n.children || []), t.return = e, t);
		}
		function d(e, t, n, r, a) {
			return t === null || t.tag !== 7 ? (t = cl(n, e.mode, r, a), t.return = e, t) : (t = i(t, n), t.return = e, t);
		}
		function f(e, t, n) {
			if (typeof t == "string" && t !== "" || typeof t == "number" || typeof t == "bigint") return t = ll("" + t, e.mode, n), t.return = e, t;
			if (typeof t == "object" && t) {
				switch (t.$$typeof) {
					case E: return n = sl(t.type, t.key, t.props, null, e.mode, n), af(n, t), n.return = e, n;
					case ee: return t = dl(t, e.mode, n), t.return = e, t;
					case M: return t = wd(t), f(e, t, n);
				}
				if (pe(t) || ue(t)) return t = cl(t, e.mode, n, null), t.return = e, t;
				if (typeof t.then == "function") return f(e, rf(t), n);
				if (t.$$typeof === A) return f(e, Cu(e, t), n);
				of(e, t);
			}
			return null;
		}
		function p(e, t, n, r) {
			var i = t === null ? null : t.key;
			if (typeof n == "string" && n !== "" || typeof n == "number" || typeof n == "bigint") return i === null ? c(e, t, "" + n, r) : null;
			if (typeof n == "object" && n) {
				switch (n.$$typeof) {
					case E: return n.key === i ? l(e, t, n, r) : null;
					case ee: return n.key === i ? u(e, t, n, r) : null;
					case M: return n = wd(n), p(e, t, n, r);
				}
				if (pe(n) || ue(n)) return i === null ? d(e, t, n, r, null) : null;
				if (typeof n.then == "function") return p(e, t, rf(n), r);
				if (n.$$typeof === A) return p(e, t, Cu(e, n), r);
				of(e, n);
			}
			return null;
		}
		function m(e, t, n, r, i) {
			if (typeof r == "string" && r !== "" || typeof r == "number" || typeof r == "bigint") return e = e.get(n) || null, c(t, e, "" + r, i);
			if (typeof r == "object" && r) {
				switch (r.$$typeof) {
					case E: return e = e.get(r.key === null ? n : r.key) || null, l(t, e, r, i);
					case ee: return e = e.get(r.key === null ? n : r.key) || null, u(t, e, r, i);
					case M: return r = wd(r), m(e, t, n, r, i);
				}
				if (pe(r) || ue(r)) return e = e.get(n) || null, d(t, e, r, i, null);
				if (typeof r.then == "function") return m(e, t, n, rf(r), i);
				if (r.$$typeof === A) return m(e, t, n, Cu(t, r), i);
				of(t, r);
			}
			return null;
		}
		function h(i, a, s, c) {
			for (var l = null, u = null, d = a, h = a = 0, g = null; d !== null && h < s.length; h++) {
				d.index > h ? (g = d, d = null) : g = d.sibling;
				var _ = p(i, d, s[h], c);
				if (_ === null) {
					d === null && (d = g);
					break;
				}
				e && d && _.alternate === null && t(i, d), a = o(_, a, h), u === null ? l = _ : u.sibling = _, u = _, d = g;
			}
			if (h === s.length) return n(i, d), V && Cl(i, h), l;
			if (d === null) {
				for (; h < s.length; h++) (d = f(i, s[h], c)) !== null && (a = o(d, a, h), u === null ? l = d : u.sibling = d, u = d);
				return V && Cl(i, h), l;
			}
			for (d = r(d); h < s.length; h++) (g = m(d, i, h, s[h], c)) !== null && (e && (_ = g.alternate) !== null && d.delete(_.key === null ? h : _.key), a = o(g, a, h), u === null ? l = g : u.sibling = g, u = g);
			return e && d.forEach(function(e) {
				return t(i, e);
			}), V && Cl(i, h), l;
		}
		function g(i, s, c, l) {
			if (c == null) throw Error(a(151));
			for (var u = null, d = null, h = s, g = s = 0, _ = null, v = c.next(); h !== null && !v.done; g++, v = c.next()) {
				h.index > g ? (_ = h, h = null) : _ = h.sibling;
				var y = p(i, h, v.value, l);
				if (y === null) {
					h === null && (h = _);
					break;
				}
				e && h && y.alternate === null && t(i, h), s = o(y, s, g), d === null ? u = y : d.sibling = y, d = y, h = _;
			}
			if (v.done) return n(i, h), V && Cl(i, g), u;
			if (h === null) {
				for (; !v.done; g++, v = c.next()) (v = f(i, v.value, l)) !== null && (s = o(v, s, g), d === null ? u = v : d.sibling = v, d = v);
				return V && Cl(i, g), u;
			}
			for (h = r(h); !v.done; g++, v = c.next()) (v = m(h, i, g, v.value, l)) !== null && (e && (_ = v.alternate) !== null && h.delete(_.key === null ? g : _.key), s = o(v, s, g), d === null ? u = v : d.sibling = v, d = v);
			return e && h.forEach(function(e) {
				return t(i, e);
			}), V && Cl(i, g), u;
		}
		function _(e, r, o, c) {
			if (typeof o == "object" && o && o.type === D && o.key === null && o.props.ref === void 0 && (o = o.props.children), typeof o == "object" && o) {
				switch (o.$$typeof) {
					case E:
						e: {
							for (var l = o.key; r !== null;) {
								if (r.key === l) {
									if ((l = o.type) === D) {
										if (r.tag === 7) {
											n(e, r.sibling), c = i(r, o.props.children), af(c, o), c.return = e, e = c;
											break e;
										}
									} else if (r.elementType === l || typeof l == "object" && l && l.$$typeof === M && wd(l) === r.type) {
										n(e, r.sibling), c = i(r, o.props), af(c, o), c.return = e, e = c;
										break e;
									}
									n(e, r);
									break;
								}
								t(e, r), r = r.sibling;
							}
							o.type === D ? (c = cl(o.props.children, e.mode, c, o.key), af(c, o), c.return = e, e = c) : (c = sl(o.type, o.key, o.props, null, e.mode, c), af(c, o), c.return = e, e = c);
						}
						return s(e);
					case ee:
						e: {
							for (l = o.key; r !== null;) {
								if (r.key === l) {
									if (r.tag === 4 && r.stateNode.containerInfo === o.containerInfo && r.stateNode.implementation === o.implementation) {
										n(e, r.sibling), c = i(r, o.children || []), c.return = e, e = c;
										break e;
									}
									n(e, r);
									break;
								}
								t(e, r), r = r.sibling;
							}
							c = dl(o, e.mode, c), c.return = e, e = c;
						}
						return s(e);
					case M: return o = wd(o), _(e, r, o, c);
				}
				if (pe(o)) return h(e, r, o, c);
				if (ue(o)) {
					if (typeof (l = ue(o)) != "function") throw Error(a(150));
					return o = l.call(o), g(e, r, o, c);
				}
				if (typeof o.then == "function") return _(e, r, rf(o), c);
				if (o.$$typeof === A) return _(e, r, Cu(e, o), c);
				of(e, o);
			}
			return typeof o == "string" && o !== "" || typeof o == "number" || typeof o == "bigint" ? (o = "" + o, r !== null && r.tag === 6 ? (n(e, r.sibling), c = i(r, o), c.return = e, e = c) : (n(e, r), c = ll(o, e.mode, c), c.return = e, e = c), s(e)) : n(e, r);
		}
		return function(e, t, n, r) {
			try {
				nf = 0;
				var i = _(e, t, n, r);
				return tf = null, i;
			} catch (t) {
				if (t === vd || t === bd) throw t;
				var a = rl(29, t, null, e.mode);
				return a.lanes = r, a.return = e, a;
			}
		};
	}
	var cf = sf(!0), lf = sf(!1), uf = !1;
	function df(e) {
		e.updateQueue = {
			baseState: e.memoizedState,
			firstBaseUpdate: null,
			lastBaseUpdate: null,
			shared: {
				pending: null,
				lanes: 0,
				hiddenCallbacks: null
			},
			callbacks: null
		};
	}
	function ff(e, t) {
		e = e.updateQueue, t.updateQueue === e && (t.updateQueue = {
			baseState: e.baseState,
			firstBaseUpdate: e.firstBaseUpdate,
			lastBaseUpdate: e.lastBaseUpdate,
			shared: e.shared,
			callbacks: null
		});
	}
	function pf(e) {
		return {
			lane: e,
			tag: 0,
			payload: null,
			callback: null,
			next: null
		};
	}
	function mf(e, t, n) {
		var r = e.updateQueue;
		if (r === null) return null;
		if (r = r.shared, K & 2) {
			var i = r.pending;
			return i === null ? t.next = t : (t.next = i.next, i.next = t), r.pending = t, t = el(e), Ec(e, null, n), t;
		}
		return Cc(e, r, t, n), el(e);
	}
	function hf(e, t, n) {
		if ((t = t.updateQueue) !== null && (t = t.shared, n & 4194048)) {
			var r = t.lanes;
			r &= e.pendingLanes, n |= r, t.lanes = n, fn(e, n);
		}
	}
	function gf(e, t) {
		var n = e.updateQueue, r = e.alternate;
		if (r !== null && (r = r.updateQueue, n === r)) {
			var i = null, a = null;
			if ((n = n.firstBaseUpdate) !== null) {
				do {
					var o = {
						lane: n.lane,
						tag: n.tag,
						payload: n.payload,
						callback: null,
						next: null
					};
					a === null ? i = a = o : a = a.next = o, n = n.next;
				} while (n !== null);
				a === null ? i = a = t : a = a.next = t;
			} else i = a = t;
			n = {
				baseState: r.baseState,
				firstBaseUpdate: i,
				lastBaseUpdate: a,
				shared: r.shared,
				callbacks: r.callbacks
			}, e.updateQueue = n;
		} else (e = n.lastBaseUpdate) === null ? n.firstBaseUpdate = t : e.next = t, n.lastBaseUpdate = t;
	}
	var _f = !1;
	function vf() {
		if (_f) {
			var e = ld;
			if (e !== null) throw e;
		}
	}
	function yf(e, t, n, r) {
		_f = !1;
		var i = e.updateQueue;
		uf = !1;
		var a = i.firstBaseUpdate, o = i.lastBaseUpdate, s = i.shared.pending;
		if (s !== null) {
			i.shared.pending = null;
			var c = s, l = c.next;
			c.next = null, o === null ? a = l : o.next = l, o = c;
			var u = e.alternate;
			u !== null && (u = u.updateQueue, (s = u.lastBaseUpdate) !== o && (s === null ? u.firstBaseUpdate = l : s.next = l, u.lastBaseUpdate = c));
		}
		if (a !== null) {
			var d = i.baseState;
			o = 0, u = l = c = null, s = a;
			do {
				var f = s.lane & -536870913, p = f !== s.lane;
				if (p ? (Y & f) === f : (r & f) === f) {
					f !== 0 && f === cd && (_f = !0), u !== null && (u = u.next = {
						lane: 0,
						tag: s.tag,
						payload: s.payload,
						callback: null,
						next: null
					});
					e: {
						var m = e, h = s;
						f = t;
						var g = n;
						switch (h.tag) {
							case 1:
								if (typeof (m = h.payload) == "function") {
									d = m.call(g, d, f);
									break e;
								}
								d = m;
								break e;
							case 3: m.flags = m.flags & -65537 | 128;
							case 0:
								if (m = h.payload, (f = typeof m == "function" ? m.call(g, d, f) : m) == null) break e;
								d = w({}, d, f);
								break e;
							case 2: uf = !0;
						}
					}
					(f = s.callback) !== null && (e.flags |= 64, p && (e.flags |= 8192), (p = i.callbacks) === null ? i.callbacks = [f] : p.push(f));
				} else p = {
					lane: f,
					tag: s.tag,
					payload: s.payload,
					callback: s.callback,
					next: null
				}, u === null ? (l = u = p, c = d) : u = u.next = p, o |= f;
				if ((s = s.next) === null) {
					if ((s = i.shared.pending) === null) break;
					p = s, s = p.next, p.next = null, i.lastBaseUpdate = p, i.shared.pending = null;
				}
			} while (1);
			u === null && (c = d), i.baseState = c, i.firstBaseUpdate = l, i.lastBaseUpdate = u, a === null && (i.shared.lanes = 0), r2 |= o, e.lanes = o, e.memoizedState = d;
		}
	}
	function bf(e, t) {
		if (typeof e != "function") throw Error(a(191, e));
		e.call(t);
	}
	function xf(e, t) {
		var n = e.callbacks;
		if (n !== null) for (e.callbacks = null, e = 0; e < n.length; e++) bf(n[e], t);
	}
	var Sf = _e(null), Cf = _e(0);
	function wf(e, t) {
		e = t2, I(Cf, e), I(Sf, t), t2 = e | t.baseLanes;
	}
	function Tf() {
		I(Cf, t2), I(Sf, Sf.current);
	}
	function Ef() {
		t2 = Cf.current, ve(Sf), ve(Cf);
	}
	var ep = _e(null), tp = null;
	function np(e) {
		var t = e.alternate;
		I(sp, sp.current & 1), I(ep, e), tp === null && (t === null || Sf.current !== null || t.memoizedState !== null) && (tp = e);
	}
	function rp(e) {
		I(sp, sp.current), I(ep, e), tp === null && (tp = e);
	}
	function ip(e) {
		e.tag === 22 ? (I(sp, sp.current), I(ep, e), tp === null && (tp = e)) : ap();
	}
	function ap() {
		I(sp, sp.current), I(ep, ep.current);
	}
	function op(e) {
		ve(ep), tp === e && (tp = null), ve(sp);
	}
	var sp = _e(0);
	function cp(e, t) {
		I(ep, ep.current), I(sp, t);
	}
	function lp(e) {
		ve(sp), ve(ep), tp === e && (tp = null);
	}
	function up(e) {
		for (var t = e; t !== null;) {
			if (t.tag === 13) {
				var n = t.memoizedState;
				if (n !== null && ((n = n.dehydrated) === null || E8(n) || ex(n))) return t;
			} else if (t.tag === 19 && t.memoizedProps.revealOrder !== "independent") {
				if (t.flags & 128) return t;
			} else if (t.child !== null) {
				t.child.return = t, t = t.child;
				continue;
			}
			if (t === e) break;
			for (; t.sibling === null;) {
				if (t.return === null || t.return === e) return null;
				t = t.return;
			}
			t.sibling.return = t.return, t = t.sibling;
		}
		return null;
	}
	var dp = 0, H = null, U = null, fp = null, pp = !1, mp = !1, hp = !1, gp = 0, _p = 0, vp = null, yp = 0;
	function bp() {
		throw Error(a(321));
	}
	function xp(e, t) {
		if (t === null) return !1;
		for (var n = 0; n < t.length && n < e.length; n++) if (!fs(e[n], t[n])) return !1;
		return !0;
	}
	function Sp(e, t, n, r, i, a) {
		return dp = a, H = t, t.memoizedState = null, t.updateQueue = null, t.lanes = 0, P.H = e === null || e.memoizedState === null ? fg : pg, hp = !1, a = n(r, i), hp = !1, mp && (a = wp(t, n, r, i)), Cp(e), a;
	}
	function Cp(e) {
		P.H = dg;
		var t = U !== null && U.next !== null;
		if (dp = 0, fp = U = H = null, pp = !1, _p = 0, vp = null, t) throw Error(a(300));
		e === null || r_ || (e = e.dependencies) !== null && bu(e) && (r_ = !0);
	}
	function wp(e, t, n, r) {
		H = e;
		var i = 0;
		do {
			if (mp && (vp = null), _p = 0, mp = !1, 25 <= i) throw Error(a(301));
			if (i += 1, fp = U = null, e.updateQueue != null) {
				var o = e.updateQueue;
				o.lastEffect = null, o.events = null, o.stores = null, o.memoCache != null && (o.memoCache.index = 0);
			}
			P.H = mg, o = t(n, r);
		} while (mp);
		return o;
	}
	function Tp() {
		var e = P.H, t = e.useState()[0];
		return t = typeof t.then == "function" ? am(t) : t, e = e.useState()[0], (U === null ? null : U.memoizedState) !== e && (H.flags |= 1024), t;
	}
	function Ep() {
		var e = gp !== 0;
		return gp = 0, e;
	}
	function em(e, t, n) {
		t.updateQueue = e.updateQueue, t.flags &= -2053, e.lanes &= ~n;
	}
	function tm(e) {
		if (pp) {
			for (e = e.memoizedState; e !== null;) {
				var t = e.queue;
				t !== null && (t.pending = null), e = e.next;
			}
			pp = !1;
		}
		dp = 0, fp = U = H = null, mp = !1, _p = gp = 0, vp = null;
	}
	function nm() {
		var e = {
			memoizedState: null,
			baseState: null,
			baseQueue: null,
			queue: null,
			next: null
		};
		return fp === null ? H.memoizedState = fp = e : fp = fp.next = e, fp;
	}
	function rm() {
		if (U === null) {
			var e = H.alternate;
			e = e === null ? null : e.memoizedState;
		} else e = U.next;
		var t = fp === null ? H.memoizedState : fp.next;
		if (t !== null) fp = t, U = e;
		else {
			if (e === null) throw H.alternate === null ? Error(a(467)) : Error(a(310));
			U = e, e = {
				memoizedState: U.memoizedState,
				baseState: U.baseState,
				baseQueue: U.baseQueue,
				queue: U.queue,
				next: null
			}, fp === null ? H.memoizedState = fp = e : fp = fp.next = e;
		}
		return fp;
	}
	function im() {
		return {
			lastEffect: null,
			events: null,
			stores: null,
			memoCache: null
		};
	}
	function am(e) {
		var t = _p;
		return _p += 1, vp === null && (vp = []), e = Cd(vp, e, t), t = H, (fp === null ? t.memoizedState : fp.next) === null && (t = t.alternate, P.H = t === null || t.memoizedState === null ? fg : pg), e;
	}
	function om(e) {
		if (typeof e == "object" && e) {
			if (typeof e.then == "function") return am(e);
			if (e.$$typeof === ce) return;
			if (e.$$typeof === A) return Su(e);
		}
		throw Error(a(438, String(e)));
	}
	function sm(e) {
		var t = null, n = H.updateQueue;
		if (n !== null && (t = n.memoCache), t == null) {
			var r = H.alternate;
			r !== null && (r = r.updateQueue) !== null && (r = r.memoCache) != null && (t = {
				data: r.data.map(function(e) {
					return e.slice();
				}),
				index: 0
			});
		}
		if (t ??= {
			data: [],
			index: 0
		}, n === null && (n = im(), H.updateQueue = n), n.memoCache = t, (n = t.data[t.index]) === void 0) for (n = t.data[t.index] = Array(e), r = 0; r < e; r++) n[r] = oe;
		return t.index++, n;
	}
	function cm(e, t) {
		return typeof t == "function" ? t(e) : t;
	}
	function lm(e) {
		return um(rm(), U, e);
	}
	function um(e, t, n) {
		var r = e.queue;
		if (r === null) throw Error(a(311));
		r.lastRenderedReducer = n;
		var i = e.baseQueue, o = r.pending;
		if (o !== null) {
			if (i !== null) {
				var s = i.next;
				i.next = o.next, o.next = s;
			}
			t.baseQueue = i = o, r.pending = null;
		}
		if (o = e.baseState, i === null) e.memoizedState = o;
		else {
			t = i.next;
			var c = s = null, l = null, u = t, d = !1;
			do {
				var f = u.lane & -536870913;
				if (f === u.lane ? (dp & f) === f : (Y & f) === f) {
					var p = u.revertLane;
					if (p === 0) l !== null && (l = l.next = {
						lane: 0,
						revertLane: 0,
						gesture: null,
						action: u.action,
						hasEagerState: u.hasEagerState,
						eagerState: u.eagerState,
						next: null
					}), f === cd && (d = !0);
					else if ((dp & p) === p) {
						u = u.next, p === cd && (d = !0);
						continue;
					} else f = {
						lane: 0,
						revertLane: u.revertLane,
						gesture: null,
						action: u.action,
						hasEagerState: u.hasEagerState,
						eagerState: u.eagerState,
						next: null
					}, l === null ? (c = l = f, s = o) : l = l.next = f, H.lanes |= p, r2 |= p;
					f = u.action, hp && n(o, f), o = u.hasEagerState ? u.eagerState : n(o, f);
				} else p = {
					lane: f,
					revertLane: u.revertLane,
					gesture: u.gesture,
					action: u.action,
					hasEagerState: u.hasEagerState,
					eagerState: u.eagerState,
					next: null
				}, l === null ? (c = l = p, s = o) : l = l.next = p, H.lanes |= f, r2 |= f;
				u = u.next;
			} while (u !== null && u !== t);
			if (l === null ? s = o : l.next = c, !fs(o, e.memoizedState) && (r_ = !0, d && (n = ld) !== null)) throw n;
			e.memoizedState = o, e.baseState = s, e.baseQueue = l, r.lastRenderedState = o;
		}
		return i === null && (r.lanes = 0), [e.memoizedState, r.dispatch];
	}
	function dm(e) {
		var t = rm(), n = t.queue;
		if (n === null) throw Error(a(311));
		n.lastRenderedReducer = e;
		var r = n.dispatch, i = n.pending, o = t.memoizedState;
		if (i !== null) {
			n.pending = null;
			var s = i = i.next;
			do
				o = e(o, s.action), s = s.next;
			while (s !== i);
			fs(o, t.memoizedState) || (r_ = !0), t.memoizedState = o, t.baseQueue === null && (t.baseState = o), n.lastRenderedState = o;
		}
		return [o, r];
	}
	function fm(e, t, n) {
		var r = H, i = rm(), o = V;
		if (o) {
			if (n === void 0) throw Error(a(407));
			n = n();
		} else n = t();
		var s = !fs((U || i).memoizedState, n);
		if (s && (i.memoizedState = n, r_ = !0), i = i.queue, uh(hm.bind(null, r, i, e), [e]), e = i.getSnapshot !== t || s || fp !== null && !!(fp.memoizedState.tag & 1), ah(e ? 9 : 8, { destroy: void 0 }, mm.bind(null, r, i, n, t), null), e) {
			if (r.flags |= 2048, q === null) throw Error(a(349));
			o || dp & 127 || pm(r, t, n);
		}
		return n;
	}
	function pm(e, t, n) {
		e.flags |= 16384, e = {
			getSnapshot: t,
			value: n
		}, (t = H.updateQueue) === null ? (t = im(), H.updateQueue = t, t.stores = [e]) : (n = t.stores) === null ? t.stores = [e] : n.push(e);
	}
	function mm(e, t, n, r) {
		t.value = n, t.getSnapshot = r, gm(t) && _m(e);
	}
	function hm(e, t, n) {
		return n(function() {
			gm(t) && _m(e);
		});
	}
	function gm(e) {
		var t = e.getSnapshot;
		e = e.value;
		try {
			var n = t();
			return !fs(e, n);
		} catch {
			return !0;
		}
	}
	function _m(e) {
		var t = Tc(e, 2);
		t !== null && i4(t, e, 2);
	}
	function vm(e) {
		var t = nm();
		if (typeof e == "function") {
			var n = e;
			if (e = n(), hp) {
				St(!0);
				try {
					n();
				} finally {
					St(!1);
				}
			}
		}
		return t.memoizedState = t.baseState = e, t.queue = {
			pending: null,
			lanes: 0,
			dispatch: null,
			lastRenderedReducer: cm,
			lastRenderedState: e
		}, t;
	}
	function ym(e, t, n, r) {
		return e.baseState = n, um(e, U, typeof r == "function" ? r : cm);
	}
	function bm(e, t, n, r, i) {
		if (cg(e)) throw Error(a(485));
		if ((e = t.action) !== null) {
			var o = {
				payload: i,
				action: e,
				next: null,
				isTransition: !0,
				status: "pending",
				value: null,
				reason: null,
				listeners: [],
				then: function(e) {
					o.listeners.push(e);
				}
			};
			P.T === null ? o.isTransition = !1 : n(!0), r(o), (n = t.pending) === null ? (o.next = t.pending = o, xm(t, o)) : (o.next = n.next, t.pending = n.next = o);
		}
	}
	function xm(e, t) {
		var n = t.action, r = t.payload, i = e.state;
		if (t.isTransition) {
			var a = P.T, o = {};
			o.types = a === null ? null : a.types, P.T = o;
			try {
				var s = n(i, r), c = P.S;
				c !== null && c(o, s), Sm(e, t, s);
			} catch (n) {
				wm(e, t, n);
			} finally {
				a !== null && o.types !== null && (a.types = o.types), P.T = a;
			}
		} else try {
			a = n(i, r), Sm(e, t, a);
		} catch (n) {
			wm(e, t, n);
		}
	}
	function Sm(e, t, n) {
		typeof n == "object" && n && typeof n.then == "function" ? n.then(function(n) {
			Cm(e, t, n);
		}, function(n) {
			return wm(e, t, n);
		}) : Cm(e, t, n);
	}
	function Cm(e, t, n) {
		t.status = "fulfilled", t.value = n, Tm(t), e.state = n, (t = e.pending) !== null && ((n = t.next) === t ? e.pending = null : (n = n.next, t.next = n, xm(e, n)));
	}
	function wm(e, t, n) {
		var r = e.pending;
		if (e.pending = null, r !== null) {
			r = r.next;
			do
				t.status = "rejected", t.reason = n, Tm(t), t = t.next;
			while (t !== r);
		}
		e.action = null;
	}
	function Tm(e) {
		e = e.listeners;
		for (var t = 0; t < e.length; t++) (0, e[t])();
	}
	function Em(e, t) {
		return t;
	}
	function eh(e, t) {
		if (V) {
			var n = q.formState;
			if (n !== null) {
				e: {
					var r = H;
					if (V) {
						if (B) {
							t: {
								for (var i = B, a = ru; i.nodeType !== 8;) if (!a || (i = nx(i.nextSibling)) === null) {
									i = null;
									break t;
								}
								a = i.data, i = a === "F!" || a === "F" ? i : null;
							}
							if (i) {
								B = nx(i.nextSibling), r = i.data === "F!";
								break e;
							}
						}
						au(r);
					}
					r = !1;
				}
				r && (t = n[0]);
			}
		}
		return n = nm(), n.memoizedState = n.baseState = t, r = {
			pending: null,
			lanes: 0,
			dispatch: null,
			lastRenderedReducer: Em,
			lastRenderedState: t
		}, n.queue = r, n = ag.bind(null, H, r), r.dispatch = n, r = vm(!1), a = sg.bind(null, H, !1, r.queue), r = nm(), i = {
			state: t,
			dispatch: null,
			action: e,
			pending: null
		}, r.queue = i, n = bm.bind(null, H, i, a, n), i.dispatch = n, r.memoizedState = e, [
			t,
			n,
			!1
		];
	}
	function th(e) {
		return nh(rm(), U, e);
	}
	function nh(e, t, n) {
		if (t = um(e, t, Em)[0], e = lm(cm)[0], typeof t == "object" && t && typeof t.then == "function") try {
			var r = am(t);
		} catch (e) {
			throw e === vd ? bd : e;
		}
		else r = t;
		t = rm();
		var i = t.queue, a = i.dispatch;
		return n !== t.memoizedState && (H.flags |= 2048, ah(9, { destroy: void 0 }, rh.bind(null, i, n), null)), [
			r,
			a,
			e
		];
	}
	function rh(e, t) {
		e.action = t;
	}
	function ih(e) {
		var t = rm(), n = U;
		if (n !== null) return nh(t, n, e);
		rm(), t = t.memoizedState, n = rm();
		var r = n.queue.dispatch;
		return n.memoizedState = e, [
			t,
			r,
			!1
		];
	}
	function ah(e, t, n, r) {
		return e = {
			tag: e,
			create: n,
			deps: r,
			inst: t,
			next: null
		}, (t = H.updateQueue) === null && (t = im(), H.updateQueue = t), (n = t.lastEffect) === null ? t.lastEffect = e.next = e : (r = n.next, n.next = e, e.next = r, t.lastEffect = e), e;
	}
	function oh() {
		return rm().memoizedState;
	}
	function sh(e, t, n, r) {
		var i = nm();
		H.flags |= e, i.memoizedState = ah(1 | t, { destroy: void 0 }, n, r === void 0 ? null : r);
	}
	function ch(e, t, n, r) {
		var i = rm();
		r = r === void 0 ? null : r;
		var a = i.memoizedState.inst;
		U !== null && r !== null && xp(r, U.memoizedState.deps) ? i.memoizedState = ah(t, a, n, r) : (H.flags |= e, i.memoizedState = ah(1 | t, a, n, r));
	}
	function lh(e, t) {
		sh(8390656, 8, e, t);
	}
	function uh(e, t) {
		ch(2048, 8, e, t);
	}
	function dh(e) {
		H.flags |= 4;
		var t = H.updateQueue;
		if (t === null) t = im(), H.updateQueue = t, t.events = [e];
		else {
			var n = t.events;
			n === null ? t.events = [e] : n.push(e);
		}
	}
	function fh(e) {
		var t = rm().memoizedState;
		return dh({
			ref: t,
			nextImpl: e
		}), function() {
			if (K & 2) throw Error(a(440));
			return t.impl.apply(void 0, arguments);
		};
	}
	function ph(e, t) {
		return ch(4, 2, e, t);
	}
	function mh(e, t) {
		return ch(4, 4, e, t);
	}
	function hh(e, t) {
		if (typeof t == "function") {
			e = e();
			var n = t(e);
			return function() {
				typeof n == "function" ? n() : t(null);
			};
		}
		if (t != null) return e = e(), t.current = e, function() {
			t.current = null;
		};
	}
	function gh(e, t, n) {
		n = n == null ? null : n.concat([e]), ch(4, 4, hh.bind(null, t, e), n);
	}
	function _h() {}
	function vh(e, t) {
		var n = rm();
		t = t === void 0 ? null : t;
		var r = n.memoizedState;
		return t !== null && xp(t, r[1]) ? r[0] : (n.memoizedState = [e, t], e);
	}
	function yh(e, t) {
		var n = rm();
		t = t === void 0 ? null : t;
		var r = n.memoizedState;
		if (t !== null && xp(t, r[1])) return r[0];
		if (r = e(), hp) {
			St(!0);
			try {
				e();
			} finally {
				St(!1);
			}
		}
		return n.memoizedState = [r, t], r;
	}
	function bh(e, t, n) {
		return n === void 0 || dp & 0x40000000 && !(Y & 261930) ? e.memoizedState = t : (e.memoizedState = n, e = n4(), H.lanes |= e, r2 |= e, n);
	}
	function xh(e, t, n, r) {
		return fs(n, t) ? n : Sf.current === null ? !(dp & 106) || dp & 0x40000000 && !(Y & 261930) ? (r_ = !0, e.memoizedState = n) : (e = n4(), H.lanes |= e, r2 |= e, t) : (e = bh(e, n, r), fs(e, t) || (r_ = !0), e);
	}
	function Sh(e, t, n, r, i) {
		var a = F.p;
		F.p = a !== 0 && 8 > a ? a : 8;
		var o = P.T, s = {};
		s.types = o === null ? null : o.types, P.T = s, sg(e, !1, t, n);
		try {
			var c = i(), l = P.S;
			l !== null && l(s, c), typeof c == "object" && c && typeof c.then == "function" ? og(e, t, fd(c, r), t4(e)) : og(e, t, r, t4(e));
		} catch (n) {
			og(e, t, {
				then: function() {},
				status: "rejected",
				reason: n
			}, t4());
		} finally {
			F.p = a, o !== null && s.types !== null && (o.types = s.types), P.T = o;
		}
	}
	function Ch() {}
	function wh(e, t, n, r) {
		if (e.tag !== 5) throw Error(a(476));
		Sh(e, Th(e).queue, t, me, n === null ? Ch : function() {
			return Eh(e), n(r);
		});
	}
	function Th(e) {
		var t = e.memoizedState;
		if (t !== null) return t;
		t = {
			memoizedState: me,
			baseState: me,
			baseQueue: null,
			queue: {
				pending: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: cm,
				lastRenderedState: me
			},
			next: null
		};
		var n = {};
		return t.next = {
			memoizedState: n,
			baseState: n,
			baseQueue: null,
			queue: {
				pending: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: cm,
				lastRenderedState: n
			},
			next: null
		}, e.memoizedState = t, (e = e.alternate) !== null && (e.memoizedState = t), t;
	}
	function Eh(e) {
		var t = Th(e);
		t.next === null && (t = e.alternate.memoizedState), og(e, t.next.queue, {}, t4());
	}
	function eg() {
		return Su(_5);
	}
	function tg() {
		return rm().memoizedState;
	}
	function ng() {
		return rm().memoizedState;
	}
	function rg(e) {
		for (var t = e.return; t !== null;) {
			switch (t.tag) {
				case 24:
				case 3:
					var n = t4();
					e = pf(n);
					var r = mf(t, e, n);
					r !== null && (i4(r, t, n), hf(r, t, n)), t = { cache: nd() }, e.payload = t;
					return;
			}
			t = t.return;
		}
	}
	function ig(e, t, n) {
		var r = t4();
		n = {
			lane: r,
			revertLane: 0,
			gesture: null,
			action: n,
			hasEagerState: !1,
			eagerState: null,
			next: null
		}, cg(e) ? lg(t, n) : (n = wc(e, t, n, r)) !== null && (i4(n, e, r), ug(n, t, r));
	}
	function ag(e, t, n) {
		og(e, t, n, t4());
	}
	function og(e, t, n, r) {
		var i = {
			lane: r,
			revertLane: 0,
			gesture: null,
			action: n,
			hasEagerState: !1,
			eagerState: null,
			next: null
		};
		if (cg(e)) lg(t, i);
		else {
			var a = e.alternate;
			if (e.lanes === 0 && (a === null || a.lanes === 0) && (a = t.lastRenderedReducer) !== null) try {
				var o = t.lastRenderedState, s = a(o, n);
				if (i.hasEagerState = !0, i.eagerState = s, fs(s, o)) return Cc(e, t, i, 0), q === null && Sc(), !1;
			} catch {}
			if ((n = wc(e, t, i, r)) !== null) return i4(n, e, r), ug(n, t, r), !0;
		}
		return !1;
	}
	function sg(e, t, n, r) {
		if (r = {
			lane: 2,
			revertLane: t6(),
			gesture: null,
			action: r,
			hasEagerState: !1,
			eagerState: null,
			next: null
		}, cg(e)) {
			if (t) throw Error(a(479));
		} else (t = wc(e, n, r, 2)) !== null && i4(t, e, 2);
	}
	function cg(e) {
		var t = e.alternate;
		return e === H || t !== null && t === H;
	}
	function lg(e, t) {
		mp = pp = !0;
		var n = e.pending;
		n === null ? t.next = t : (t.next = n.next, n.next = t), e.pending = t;
	}
	function ug(e, t, n) {
		if (n & 4194048) {
			var r = t.lanes;
			r &= e.pendingLanes, n |= r, t.lanes = n, fn(e, n);
		}
	}
	var dg = {
		readContext: Su,
		use: om,
		useCallback: bp,
		useContext: bp,
		useEffect: bp,
		useImperativeHandle: bp,
		useLayoutEffect: bp,
		useInsertionEffect: bp,
		useMemo: bp,
		useReducer: bp,
		useRef: bp,
		useState: bp,
		useDebugValue: bp,
		useDeferredValue: bp,
		useTransition: bp,
		useSyncExternalStore: bp,
		useId: bp,
		useHostTransitionStatus: bp,
		useFormState: bp,
		useActionState: bp,
		useOptimistic: bp,
		useMemoCache: bp,
		useCacheRefresh: bp,
		useEffectEvent: bp
	}, fg = {
		readContext: Su,
		use: om,
		useCallback: function(e, t) {
			return nm().memoizedState = [e, t === void 0 ? null : t], e;
		},
		useContext: Su,
		useEffect: lh,
		useImperativeHandle: function(e, t, n) {
			n = n == null ? null : n.concat([e]), sh(4194308, 4, hh.bind(null, t, e), n);
		},
		useLayoutEffect: function(e, t) {
			return sh(4194308, 4, e, t);
		},
		useInsertionEffect: function(e, t) {
			sh(4, 2, e, t);
		},
		useMemo: function(e, t) {
			var n = nm();
			t = t === void 0 ? null : t;
			var r = e();
			if (hp) {
				St(!0);
				try {
					e();
				} finally {
					St(!1);
				}
			}
			return n.memoizedState = [r, t], r;
		},
		useReducer: function(e, t, n) {
			var r = nm();
			if (n !== void 0) {
				var i = n(t);
				if (hp) {
					St(!0);
					try {
						n(t);
					} finally {
						St(!1);
					}
				}
			} else i = t;
			return r.memoizedState = r.baseState = i, e = {
				pending: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: e,
				lastRenderedState: i
			}, r.queue = e, e = e.dispatch = ig.bind(null, H, e), [r.memoizedState, e];
		},
		useRef: function(e) {
			var t = nm();
			return e = { current: e }, t.memoizedState = e;
		},
		useState: function(e) {
			e = vm(e);
			var t = e.queue, n = ag.bind(null, H, t);
			return t.dispatch = n, [e.memoizedState, n];
		},
		useDebugValue: _h,
		useDeferredValue: function(e, t) {
			return bh(nm(), e, t);
		},
		useTransition: function() {
			var e = vm(!1);
			return e = Sh.bind(null, H, e.queue, !0, !1), nm().memoizedState = e, [!1, e];
		},
		useSyncExternalStore: function(e, t, n) {
			var r = H, i = nm();
			if (V) {
				if (n === void 0) throw Error(a(407));
				n = n();
			} else {
				if (n = t(), q === null) throw Error(a(349));
				Y & 127 || pm(r, t, n);
			}
			i.memoizedState = n;
			var o = {
				value: n,
				getSnapshot: t
			};
			return i.queue = o, lh(hm.bind(null, r, o, e), [e]), r.flags |= 2048, ah(9, { destroy: void 0 }, mm.bind(null, r, o, n, t), null), n;
		},
		useId: function() {
			var e = nm(), t = q.identifierPrefix;
			if (V) {
				var n = Sl, r = xl;
				n = (r & ~(1 << 32 - Ct(r) - 1)).toString(32) + n, t = "_" + t + "R_" + n, n = gp++, 0 < n && (t += "H" + n.toString(32)), t += "_";
			} else n = yp++, t = "_" + t + "r_" + n.toString(32) + "_";
			return e.memoizedState = t;
		},
		useHostTransitionStatus: eg,
		useFormState: eh,
		useActionState: eh,
		useOptimistic: function(e) {
			var t = nm();
			t.memoizedState = t.baseState = e;
			var n = {
				pending: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: null,
				lastRenderedState: null
			};
			return t.queue = n, t = sg.bind(null, H, !0, n), n.dispatch = t, [e, t];
		},
		useMemoCache: sm,
		useCacheRefresh: function() {
			return nm().memoizedState = rg.bind(null, H);
		},
		useEffectEvent: function(e) {
			var t = nm(), n = { impl: e };
			return t.memoizedState = n, function() {
				if (K & 2) throw Error(a(440));
				return n.impl.apply(void 0, arguments);
			};
		}
	}, pg = {
		readContext: Su,
		use: om,
		useCallback: vh,
		useContext: Su,
		useEffect: uh,
		useImperativeHandle: gh,
		useInsertionEffect: ph,
		useLayoutEffect: mh,
		useMemo: yh,
		useReducer: lm,
		useRef: oh,
		useState: function() {
			return lm(cm);
		},
		useDebugValue: _h,
		useDeferredValue: function(e, t) {
			return xh(rm(), U.memoizedState, e, t);
		},
		useTransition: function() {
			var e = lm(cm)[0], t = rm().memoizedState;
			return [typeof e == "boolean" ? e : am(e), t];
		},
		useSyncExternalStore: fm,
		useId: tg,
		useHostTransitionStatus: eg,
		useFormState: th,
		useActionState: th,
		useOptimistic: function(e, t) {
			return ym(rm(), U, e, t);
		},
		useMemoCache: sm,
		useCacheRefresh: ng,
		useEffectEvent: fh
	}, mg = {
		readContext: Su,
		use: om,
		useCallback: vh,
		useContext: Su,
		useEffect: uh,
		useImperativeHandle: gh,
		useInsertionEffect: ph,
		useLayoutEffect: mh,
		useMemo: yh,
		useReducer: dm,
		useRef: oh,
		useState: function() {
			return dm(cm);
		},
		useDebugValue: _h,
		useDeferredValue: function(e, t) {
			var n = rm();
			return U === null ? bh(n, e, t) : xh(n, U.memoizedState, e, t);
		},
		useTransition: function() {
			var e = dm(cm)[0], t = rm().memoizedState;
			return [typeof e == "boolean" ? e : am(e), t];
		},
		useSyncExternalStore: fm,
		useId: tg,
		useHostTransitionStatus: eg,
		useFormState: ih,
		useActionState: ih,
		useOptimistic: function(e, t) {
			var n = rm();
			return U === null ? (n.baseState = e, [e, n.queue.dispatch]) : ym(n, U, e, t);
		},
		useMemoCache: sm,
		useCacheRefresh: ng,
		useEffectEvent: fh
	};
	function hg(e, t, n, r) {
		t = e.memoizedState, n = n(r, t), n = n == null ? t : w({}, t, n), e.memoizedState = n, e.lanes === 0 && (e.updateQueue.baseState = n);
	}
	var gg = {
		enqueueSetState: function(e, t, n) {
			e = e._reactInternals;
			var r = t4(), i = pf(r);
			i.payload = t, n != null && (i.callback = n), (t = mf(e, i, r)) !== null && (i4(t, e, r), hf(t, e, r));
		},
		enqueueReplaceState: function(e, t, n) {
			e = e._reactInternals;
			var r = t4(), i = pf(r);
			i.tag = 1, i.payload = t, n != null && (i.callback = n), (t = mf(e, i, r)) !== null && (i4(t, e, r), hf(t, e, r));
		},
		enqueueForceUpdate: function(e, t) {
			e = e._reactInternals;
			var n = t4(), r = pf(n);
			r.tag = 2, t != null && (r.callback = t), (t = mf(e, r, n)) !== null && (i4(t, e, n), hf(t, e, n));
		}
	};
	function _g(e, t, n, r, i, a, o) {
		return typeof (e = e.stateNode).shouldComponentUpdate == "function" ? e.shouldComponentUpdate(r, a, o) : t.prototype && t.prototype.isPureReactComponent ? !ps(n, r) || !ps(i, a) : !0;
	}
	function vg(e, t, n, r) {
		e = t.state, typeof t.componentWillReceiveProps == "function" && t.componentWillReceiveProps(n, r), typeof t.UNSAFE_componentWillReceiveProps == "function" && t.UNSAFE_componentWillReceiveProps(n, r), t.state !== e && gg.enqueueReplaceState(t, t.state, null);
	}
	function yg(e, t) {
		var n = t;
		if ("ref" in t) for (var r in n = {}, t) r !== "ref" && (n[r] = t[r]);
		if (e = e.defaultProps) for (var i in n === t && (n = w({}, n)), e) n[i] === void 0 && (n[i] = e[i]);
		return n;
	}
	function bg(e) {
		vc(e);
	}
	function xg(e) {
		console.error(e);
	}
	function Sg(e) {
		vc(e);
	}
	function Cg(e, t) {
		try {
			(0, e.onUncaughtError)(t.value, { componentStack: t.stack });
		} catch (e) {
			setTimeout(function() {
				throw e;
			});
		}
	}
	function wg(e, t, n) {
		try {
			(0, e.onCaughtError)(n.value, {
				componentStack: n.stack,
				errorBoundary: t.tag === 1 ? t.stateNode : null
			});
		} catch (e) {
			setTimeout(function() {
				throw e;
			});
		}
	}
	function Tg(e, t, n) {
		return n = pf(n), n.tag = 3, n.payload = { element: null }, n.callback = function() {
			Cg(e, t);
		}, n;
	}
	function Eg(e) {
		return e = pf(e), e.tag = 3, e;
	}
	function e_(e, t, n, r) {
		var i = n.type.getDerivedStateFromError;
		if (typeof i == "function") {
			var a = r.value;
			e.payload = function() {
				return i(a);
			}, e.callback = function() {
				wg(t, n, r);
			};
		}
		var o = n.stateNode;
		o !== null && typeof o.componentDidCatch == "function" && (e.callback = function() {
			wg(t, n, r), typeof i != "function" && (h2 === null ? h2 = /* @__PURE__ */ new Set([this]) : h2.add(this));
			var e = r.stack;
			this.componentDidCatch(r.value, { componentStack: e === null ? "" : e });
		});
	}
	function t_(e, t, n, r, i) {
		if (n.flags |= 32768, typeof r == "object" && r && typeof r.then == "function") {
			if ((t = n.alternate) !== null && yu(t, n, i, !0), (n = ep.current) !== null) {
				switch (n.tag) {
					case 31:
					case 13:
					case 19: return tp === null ? g4() : n.alternate === null && n2 === 0 && (n2 = 3), n.flags &= -257, n.flags |= 65536, n.lanes = i, r === xd ? n.flags |= 16384 : ((t = n.updateQueue) === null ? n.updateQueue = /* @__PURE__ */ new Set([r]) : t.add(r), u3(e, r, i)), !1;
					case 22: return n.flags |= 65536, r === xd ? n.flags |= 16384 : ((t = n.updateQueue) === null ? (t = {
						transitions: null,
						markerInstances: null,
						retryQueue: /* @__PURE__ */ new Set([r])
					}, n.updateQueue = t) : (n = t.retryQueue) === null ? t.retryQueue = /* @__PURE__ */ new Set([r]) : n.add(r), u3(e, r, i)), !1;
				}
				throw Error(a(435, n.tag));
			}
			return u3(e, r, i), g4(), !1;
		}
		if (V) return (t = ep.current) === null ? (r !== iu && (t = Error(a(423), { cause: r }), du(pl(t, n))), e = e.current.alternate, e.flags |= 65536, i &= -i, e.lanes |= i, r = pl(r, n), i = Tg(e.stateNode, r, i), gf(e, i), n2 !== 4 && (n2 = 2)) : (!(t.flags & 65536) && (t.flags |= 256), t.flags |= 65536, t.lanes = i, r !== iu && (e = Error(a(422), { cause: r }), du(pl(e, n)))), !1;
		var o = Error(a(520), { cause: r });
		if (o = pl(o, n), c2 === null ? c2 = [o] : c2.push(o), n2 !== 4 && (n2 = 2), t === null) return !0;
		r = pl(r, n), n = t;
		do {
			switch (n.tag) {
				case 3: return n.flags |= 65536, e = i & -i, n.lanes |= e, e = Tg(n.stateNode, r, e), gf(n, e), !1;
				case 1:
					if (t = n.type, o = n.stateNode, !(n.flags & 128) && (typeof t.getDerivedStateFromError == "function" || o !== null && typeof o.componentDidCatch == "function" && (h2 === null || !h2.has(o)))) return n.flags |= 65536, i &= -i, n.lanes |= i, i = Eg(i), e_(i, e, n, r), gf(n, i), !1;
					break;
				case 22: if (n.memoizedState !== null) return n.flags |= 65536, !1;
			}
			n = n.return;
		} while (n !== null);
		return !1;
	}
	var n_ = Error(a(461)), r_ = !1;
	function i_(e, t, n, r) {
		t.child = e === null ? lf(t, null, n, r) : cf(t, e.child, n, r);
	}
	function a_(e, t, n, r, i) {
		n = n.render;
		var a = t.ref;
		if ("ref" in r) {
			var o = {};
			for (var s in r) s !== "ref" && (o[s] = r[s]);
		} else o = r;
		return xu(t), r = Sp(e, t, n, o, a, i), s = Ep(), e !== null && !r_ ? (em(e, t, i), o1(e, t, i)) : (V && s && Tl(t), t.flags |= 1, i_(e, t, r, i), t.child);
	}
	function o_(e, t, n, r, i) {
		if (e === null) {
			var a = n.type;
			return typeof a == "function" && !il(a) && a.defaultProps === void 0 && n.compare === null ? (t.tag = 15, t.type = a, s_(e, t, a, r, i)) : (e = sl(n.type, null, r, t, t.mode, i), e.ref = t.ref, e.return = t, t.child = e);
		}
		if (a = e.child, !s1(e, i)) {
			var o = a.memoizedProps;
			if (n = n.compare, n = n === null ? ps : n, n(o, r) && e.ref === t.ref) return o1(e, t, i);
		}
		return t.flags |= 1, e = al(a, r), e.ref = t.ref, e.return = t, t.child = e;
	}
	function s_(e, t, n, r, i) {
		if (e !== null) {
			var a = e.memoizedProps;
			if (ps(a, r) && e.ref === t.ref) {
				if (r_ = !1, t.pendingProps = r = a, s1(e, i)) e.flags & 131072 && (r_ = !0);
				else return t.lanes = e.lanes, o1(e, t, i);
			}
		}
		return h_(e, t, n, r, i);
	}
	function c_(e, t, n, r) {
		var i = r.children, a = e === null ? null : e.memoizedState;
		if (e === null && t.stateNode === null && (t.stateNode = {
			_visibility: 1,
			_pendingMarkers: null,
			_retryCache: null,
			_transitions: null
		}), r.mode === "hidden") {
			if (t.flags & 128) {
				if (a = a === null ? n : a.baseLanes | n, e !== null) {
					for (r = t.child = e.child, i = 0; r !== null;) i = i | r.lanes | r.childLanes, r = r.sibling;
					r = i & ~a;
				} else r = 0, t.child = null;
				return u_(e, t, a, n, r);
			}
			if (n & 536870912) t.memoizedState = {
				baseLanes: 0,
				cachePool: null
			}, e !== null && gd(t, a === null ? null : a.cachePool), a === null ? Tf() : wf(t, a), ip(t);
			else return r = t.lanes = 536870912, u_(e, t, a === null ? n : a.baseLanes | n, n, r);
		} else a === null ? (e !== null && gd(t, null), Tf(), ap()) : (gd(t, a.cachePool), wf(t, a), ap(), t.memoizedState = null);
		return i_(e, t, i, n), t.child;
	}
	function l_(e, t) {
		return e !== null && e.tag === 22 || t.stateNode !== null || (t.stateNode = {
			_visibility: 1,
			_pendingMarkers: null,
			_retryCache: null,
			_transitions: null
		}), t.sibling;
	}
	function u_(e, t, n, r, i) {
		var a = hd();
		return a = a === null ? null : {
			parent: td._currentValue,
			pool: a
		}, t.memoizedState = {
			baseLanes: n,
			cachePool: a
		}, e !== null && gd(t, null), Tf(), ip(t), e !== null && yu(e, t, r, !0), t.childLanes = i, null;
	}
	function d_(e, t) {
		return t = w_({
			mode: t.mode,
			children: t.children
		}, e.mode), t.ref = e.ref, e.child = t, t.return = e, t;
	}
	function f_(e, t, n) {
		return cf(t, e.child, null, n), e = d_(t, t.pendingProps), e.flags |= 2, op(t), t.memoizedState = null, e;
	}
	function p_(e, t, n) {
		var r = t.pendingProps, i = !!(t.flags & 128);
		if (t.flags &= -129, e === null) {
			if (V) {
				if (r.mode === "hidden") return e = d_(t, r), t.lanes = 536870912, e.memoizedState = {
					baseLanes: 0,
					cachePool: null
				}, l_(null, e);
				if (rp(t), (e = B) ? (e = T8(e, ru), (e = e !== null && e.data === "&" ? e : null) !== null && (t.memoizedState = {
					dehydrated: e,
					treeContext: bl === null ? null : {
						id: xl,
						overflow: Sl
					},
					retryLane: 536870912,
					hydrationErrors: null
				}, n = ul(e), n.return = t, t.child = n, tu = t, B = null)) : e = null, e === null) throw au(t);
				return t.lanes = 536870912, null;
			}
			return d_(t, r);
		}
		var o = e.memoizedState;
		if (o !== null) {
			var s = o.dehydrated;
			if (rp(t), i) {
				if (t.flags & 256) t.flags &= -257, t = f_(e, t, n);
				else if (t.memoizedState !== null) t.child = e.child, t.flags |= 128, t = null;
				else throw Error(a(558));
			} else if (r_ || yu(e, t, n, !1), i = (n & e.childLanes) !== 0, r_ || i) {
				if (Sf.current === null) {
					if ((r = q) !== null && (s = pn(r, n)) !== 0 && s !== o.retryLane) throw o.retryLane = s, Tc(e, s), i4(r, e, s), n_;
					g4();
				}
				t = f_(e, t, n);
			} else e = o.treeContext, B = nx(s.nextSibling), tu = t, V = !0, nu = null, ru = !1, e !== null && eu(t, e), t = d_(t, r), t.flags |= 0x8001000;
			return t;
		}
		return e = al(e.child, {
			mode: r.mode,
			children: r.children
		}), e.ref = t.ref, t.child = e, e.return = t, e;
	}
	function m_(e, t) {
		var n = t.ref;
		if (n === null) e !== null && e.ref !== null && (t.flags |= 4194816);
		else {
			if (typeof n != "function" && typeof n != "object") throw Error(a(284));
			(e === null || e.ref !== n) && (t.flags |= 4194816);
		}
	}
	function h_(e, t, n, r, i) {
		return xu(t), n = Sp(e, t, n, r, void 0, i), r = Ep(), e !== null && !r_ ? (em(e, t, i), o1(e, t, i)) : (V && r && Tl(t), t.flags |= 1, i_(e, t, n, i), t.child);
	}
	function g_(e, t, n, r, i, a) {
		return xu(t), t.updateQueue = null, n = wp(t, r, n, i), Cp(e), r = Ep(), e !== null && !r_ ? (em(e, t, a), o1(e, t, a)) : (V && r && Tl(t), t.flags |= 1, i_(e, t, n, a), t.child);
	}
	function __(e, t, n, r, i) {
		if (xu(t), t.stateNode === null) {
			var a = tl, o = n.contextType;
			typeof o == "object" && o && (a = Su(o)), a = new n(r, a), t.memoizedState = a.state !== null && a.state !== void 0 ? a.state : null, a.updater = gg, t.stateNode = a, a._reactInternals = t, a = t.stateNode, a.props = r, a.state = t.memoizedState, a.refs = {}, df(t), o = n.contextType, a.context = typeof o == "object" && o ? Su(o) : tl, a.state = t.memoizedState, typeof (o = n.getDerivedStateFromProps) == "function" && (hg(t, n, o, r), a.state = t.memoizedState), typeof n.getDerivedStateFromProps == "function" || typeof a.getSnapshotBeforeUpdate == "function" || typeof a.UNSAFE_componentWillMount != "function" && typeof a.componentWillMount != "function" || (o = a.state, typeof a.componentWillMount == "function" && a.componentWillMount(), typeof a.UNSAFE_componentWillMount == "function" && a.UNSAFE_componentWillMount(), o !== a.state && gg.enqueueReplaceState(a, a.state, null), yf(t, r, a, i), vf(), a.state = t.memoizedState), typeof a.componentDidMount == "function" && (t.flags |= 4194308), r = !0;
		} else if (e === null) {
			a = t.stateNode;
			var s = t.memoizedProps, c = yg(n, s);
			a.props = c;
			var l = a.context, u = n.contextType;
			o = tl, typeof u == "object" && u && (o = Su(u));
			var d = n.getDerivedStateFromProps;
			u = typeof d == "function" || typeof a.getSnapshotBeforeUpdate == "function", s = t.pendingProps !== s, u || typeof a.UNSAFE_componentWillReceiveProps != "function" && typeof a.componentWillReceiveProps != "function" || (s || l !== o) && vg(t, a, r, o), uf = !1;
			var f = t.memoizedState;
			a.state = f, yf(t, r, a, i), vf(), l = t.memoizedState, s || f !== l || uf ? (typeof d == "function" && (hg(t, n, d, r), l = t.memoizedState), (c = uf || _g(t, n, c, r, f, l, o)) ? (u || typeof a.UNSAFE_componentWillMount != "function" && typeof a.componentWillMount != "function" || (typeof a.componentWillMount == "function" && a.componentWillMount(), typeof a.UNSAFE_componentWillMount == "function" && a.UNSAFE_componentWillMount()), typeof a.componentDidMount == "function" && (t.flags |= 4194308)) : (typeof a.componentDidMount == "function" && (t.flags |= 4194308), t.memoizedProps = r, t.memoizedState = l), a.props = r, a.state = l, a.context = o, r = c) : (typeof a.componentDidMount == "function" && (t.flags |= 4194308), r = !1);
		} else {
			a = t.stateNode, ff(e, t), o = t.memoizedProps, u = yg(n, o), a.props = u, d = t.pendingProps, f = a.context, l = n.contextType, c = tl, typeof l == "object" && l && (c = Su(l)), s = n.getDerivedStateFromProps, (l = typeof s == "function" || typeof a.getSnapshotBeforeUpdate == "function") || typeof a.UNSAFE_componentWillReceiveProps != "function" && typeof a.componentWillReceiveProps != "function" || (o !== d || f !== c) && vg(t, a, r, c), uf = !1, f = t.memoizedState, a.state = f, yf(t, r, a, i), vf();
			var p = t.memoizedState;
			o !== d || f !== p || uf || e !== null && e.dependencies !== null && bu(e.dependencies) ? (typeof s == "function" && (hg(t, n, s, r), p = t.memoizedState), (u = uf || _g(t, n, u, r, f, p, c) || e !== null && e.dependencies !== null && bu(e.dependencies)) ? (l || typeof a.UNSAFE_componentWillUpdate != "function" && typeof a.componentWillUpdate != "function" || (typeof a.componentWillUpdate == "function" && a.componentWillUpdate(r, p, c), typeof a.UNSAFE_componentWillUpdate == "function" && a.UNSAFE_componentWillUpdate(r, p, c)), typeof a.componentDidUpdate == "function" && (t.flags |= 4), typeof a.getSnapshotBeforeUpdate == "function" && (t.flags |= 1024)) : (typeof a.componentDidUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 4), typeof a.getSnapshotBeforeUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 1024), t.memoizedProps = r, t.memoizedState = p), a.props = r, a.state = p, a.context = c, r = u) : (typeof a.componentDidUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 4), typeof a.getSnapshotBeforeUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 1024), r = !1);
		}
		return a = r, m_(e, t), r = !!(t.flags & 128), a || r ? (a = t.stateNode, n = r && typeof n.getDerivedStateFromError != "function" ? null : a.render(), t.flags |= 1, e !== null && r ? (t.child = cf(t, e.child, null, i), t.child = cf(t, null, n, i)) : i_(e, t, n, i), t.memoizedState = a.state, e = t.child) : e = o1(e, t, i), e;
	}
	function v_(e, t, n, r) {
		return lu(), t.flags |= 256, i_(e, t, n, r), t.child;
	}
	var y_ = {
		dehydrated: null,
		treeContext: null,
		retryLane: 0,
		hydrationErrors: null
	};
	function b_(e) {
		return {
			baseLanes: e,
			cachePool: _d()
		};
	}
	function x_(e, t, n) {
		return e = e === null ? 0 : e.childLanes & ~n, t && (e |= o2), e;
	}
	function S_(e, t, n) {
		var r = t.pendingProps, i = !1, a = !!(t.flags & 128), o;
		if ((o = a) || (o = e !== null && e.memoizedState === null ? !1 : !!(sp.current & 2)), o && (i = !0, t.flags &= -129), o = !!(t.flags & 32), t.flags &= -33, e === null) {
			if (V) {
				if (i ? np(t) : ap(), (e = B) ? (e = T8(e, ru), (e = e !== null && e.data !== "&" ? e : null) !== null && (t.memoizedState = {
					dehydrated: e,
					treeContext: bl === null ? null : {
						id: xl,
						overflow: Sl
					},
					retryLane: 536870912,
					hydrationErrors: null
				}, n = ul(e), n.return = t, t.child = n, tu = t, B = null)) : e = null, e === null) throw au(t);
				return t.lanes = ex(e) ? 32 : 536870912, null;
			}
			return a = r.children, r = r.fallback, i ? (ap(), i = t.mode, a = w_({
				mode: "hidden",
				children: a
			}, i), r = cl(r, i, n, null), a.return = t, r.return = t, a.sibling = r, t.child = a, r = t.child, r.memoizedState = b_(n), r.childLanes = x_(e, o, n), t.memoizedState = y_, l_(null, r)) : (np(t), C_(t, a));
		}
		var s = e.memoizedState;
		if (s !== null) {
			var c = s.dehydrated;
			if (c !== null) return E_(e, t, a, o, r, c, s, n);
		}
		return i ? (ap(), i = r.fallback, a = t.mode, s = e.child, c = s.sibling, r = al(s, {
			mode: "hidden",
			children: r.children
		}), r.subtreeFlags = s.subtreeFlags & 0x47f00000, c === null ? (i = cl(i, a, n, null), i.flags |= 2) : i = al(c, i), i.return = t, r.return = t, r.sibling = i, t.child = r, l_(null, r), r = t.child, (i = e.child.memoizedState) === null ? i = b_(n) : ((a = i.cachePool) === null ? a = _d() : (s = td._currentValue, a = a.parent === s ? a : {
			parent: s,
			pool: s
		}), i = {
			baseLanes: i.baseLanes | n,
			cachePool: a
		}), r.memoizedState = i, r.childLanes = x_(e, o, n), t.memoizedState = y_, l_(e.child, r)) : (np(t), n = e.child, e = n.sibling, n = al(n, {
			mode: "visible",
			children: r.children
		}), n.return = t, n.sibling = null, e !== null && ((o = t.deletions) === null ? (t.deletions = [e], t.flags |= 16) : o.push(e)), t.child = n, t.memoizedState = null, n);
	}
	function C_(e, t) {
		return t = w_({
			mode: "visible",
			children: t
		}, e.mode), t.return = e, e.child = t;
	}
	function w_(e, t) {
		return e = rl(22, e, null, t), e.lanes = 0, e;
	}
	function T_(e, t, n) {
		return cf(t, e.child, null, n), e = C_(t, t.pendingProps.children), e.flags |= 2, t.memoizedState = null, e;
	}
	function E_(e, t, n, r, i, o, s, c) {
		if (n) return t.flags & 256 ? (np(t), t.flags &= -257, T_(e, t, c)) : t.memoizedState === null ? (ap(), o = i.fallback, s = t.mode, i = w_({
			mode: "visible",
			children: i.children
		}, s), o = cl(o, s, c, null), o.flags |= 2, i.return = t, o.return = t, i.sibling = o, t.child = i, cf(t, e.child, null, c), i = t.child, i.memoizedState = b_(c), i.childLanes = x_(e, r, c), t.memoizedState = y_, l_(null, i)) : (ap(), t.child = e.child, t.flags |= 128, null);
		if (np(t), ex(o)) {
			if (r = o.nextSibling && o.nextSibling.dataset) var l = r.dgst;
			return (r = l) !== "" && (i = Error(a(419)), i.stack = "", i.digest = r, du({
				value: i,
				source: null,
				stack: null
			})), T_(e, t, c);
		}
		if (r_ || yu(e, t, c, !1), r = (c & e.childLanes) !== 0, r_ || r) {
			if (Sf.current !== null) return T_(e, t, c);
			if ((r = q) !== null && (i = pn(r, c)) !== 0 && i !== s.retryLane) throw s.retryLane = i, Tc(e, i), i4(r, e, i), n_;
			return E8(o) || g4(), T_(e, t, c);
		}
		return E8(o) ? (t.flags |= 192, t.child = e.child, null) : (e = s.treeContext, B = nx(o.nextSibling), tu = t, V = !0, nu = null, ru = !1, e !== null && eu(t, e), t = C_(t, i.children), t.flags |= 0x8001000, t);
	}
	function e1(e, t, n) {
		e.lanes |= t;
		var r = e.alternate;
		r !== null && (r.lanes |= t), _u(e.return, t, n);
	}
	function t1(e) {
		for (var t = null; e !== null;) {
			var n = e.alternate;
			n !== null && up(n) === null && (t = e), e = e.sibling;
		}
		return t;
	}
	function n1(e, t, n, r, i, a) {
		var o = e.memoizedState;
		o === null ? e.memoizedState = {
			isBackwards: t,
			rendering: null,
			renderingStartTime: 0,
			last: r,
			tail: n,
			tailMode: i,
			treeForkCount: a
		} : (o.isBackwards = t, o.rendering = null, o.renderingStartTime = 0, o.last = r, o.tail = n, o.tailMode = i, o.treeForkCount = a);
	}
	function r1(e) {
		var t = e.child;
		for (e.child = null; t !== null;) {
			var n = t.sibling;
			t.sibling = e.child, e.child = t, t = n;
		}
	}
	function i1(e, t, n) {
		var r = t.pendingProps, i = r.revealOrder, a = r.tail;
		r = r.children;
		var o = sp.current;
		if (t.flags & 128) return cp(t, o), null;
		var s = !!(o & 2);
		if (s ? (o = o & 1 | 2, t.flags |= 128) : o &= 1, cp(t, o), i === "backwards" && e !== null ? (r1(e), i_(e, t, r, n), r1(e)) : i_(e, t, r, n), r = V ? _l : 0, !s && e !== null && e.flags & 128) e: for (e = t.child; e !== null;) {
			if (e.tag === 13) e.memoizedState !== null && e1(e, n, t);
			else if (e.tag === 19) e1(e, n, t);
			else if (e.child !== null) {
				e.child.return = e, e = e.child;
				continue;
			}
			if (e === t) break;
			for (; e.sibling === null;) {
				if (e.return === null || e.return === t) break e;
				e = e.return;
			}
			e.sibling.return = e.return, e = e.sibling;
		}
		switch (i) {
			case "backwards":
				(n = t1(t.child)) === null ? (i = t.child, t.child = null) : (i = n.sibling, n.sibling = null, r1(t)), n1(t, !0, i, null, a, r);
				break;
			case "unstable_legacy-backwards":
				for (n = null, i = t.child, t.child = null; i !== null;) {
					if ((e = i.alternate) !== null && up(e) === null) {
						t.child = i;
						break;
					}
					e = i.sibling, i.sibling = n, n = i, i = e;
				}
				n1(t, !0, n, null, a, r);
				break;
			case "together":
				n1(t, !1, null, null, void 0, r);
				break;
			case "independent":
				t.memoizedState = null;
				break;
			default: (n = t1(t.child)) === null ? (i = t.child, t.child = null) : (i = n.sibling, n.sibling = null), n1(t, !1, i, n, a, r);
		}
		return t.child;
	}
	function a1(e, t, n) {
		var r = t.pendingProps;
		return hu(t, t.type, r.value), i_(e, t, r.children, n), t.child;
	}
	function o1(e, t, n) {
		if (e !== null && (t.dependencies = e.dependencies), r2 |= t.lanes, (n & t.childLanes) === 0) {
			if (e !== null) {
				if (yu(e, t, n, !1), (n & t.childLanes) === 0) return null;
			} else return null;
		}
		if (e !== null && t.child !== e.child) throw Error(a(153));
		if (t.child !== null) {
			for (e = t.child, n = al(e, e.pendingProps), t.child = n, n.return = t; e.sibling !== null;) e = e.sibling, n = n.sibling = al(e, e.pendingProps), n.return = t;
			n.sibling = null;
		}
		return t.child;
	}
	function s1(e, t) {
		return (e.lanes & t) !== 0 || !!((e = e.dependencies) !== null && bu(e));
	}
	function c1(e, t, n) {
		switch (t.tag) {
			case 3:
				Ce(t, t.stateNode.containerInfo), hu(t, td, e.memoizedState.cache), lu();
				break;
			case 27:
			case 5:
				Te(t);
				break;
			case 4:
				Ce(t, t.stateNode.containerInfo);
				break;
			case 10:
				hu(t, t.type, t.memoizedProps.value);
				break;
			case 31:
				if (t.memoizedState !== null) return t.flags |= 128, rp(t), null;
				break;
			case 13:
				var r = t.memoizedState;
				if (r !== null) {
					if (r.dehydrated !== null) return np(t), t.flags |= 128, null;
					r = yu(e, t, n, !1);
					var i = t.child.childLanes;
					return r || (n & i) !== 0 ? S_(e, t, n) : (np(t), (e = o1(e, t, n)) === null ? null : e.sibling);
				}
				np(t);
				break;
			case 19:
				if (t.flags & 128) return i1(e, t, n);
				if (i = !!(e.flags & 128), r = (n & t.childLanes) !== 0, r ||= (yu(e, t, n, !1), (n & t.childLanes) !== 0), i) {
					if (r) return i1(e, t, n);
					t.flags |= 128;
				}
				if ((i = t.memoizedState) !== null && (i.rendering = null, i.tail = null, i.lastEffect = null), cp(t, sp.current), r) break;
				return null;
			case 22: return t.lanes = 0, c_(e, t, n, t.pendingProps);
			case 24: hu(t, td, e.memoizedState.cache);
		}
		return o1(e, t, n);
	}
	function l1(e, t, n) {
		if (e !== null) {
			if (e.memoizedProps !== t.pendingProps) r_ = !0;
			else {
				if (!s1(e, n) && !(t.flags & 128)) return r_ = !1, c1(e, t, n);
				r_ = !!(e.flags & 131072);
			}
		} else r_ = !1, V && t.flags & 1048576 && wl(t, _l, t.index);
		switch (t.lanes = 0, t.tag) {
			case 16:
				e: {
					var r = t.pendingProps;
					if (e = wd(t.elementType), t.type = e, typeof e == "function") il(e) ? (r = yg(e, r), t.tag = 1, t = __(null, t, e, r, n)) : (t.tag = 0, t = h_(null, t, e, r, n));
					else {
						if (e != null) {
							var i = e.$$typeof;
							if (i === ne) {
								t.tag = 11, t = a_(null, t, e, r, n);
								break e;
							}
							if (i === ie) {
								t.tag = 14, t = o_(null, t, e, r, n);
								break e;
							}
							if (i === A) {
								t.tag = 10, t.type = e, t = a1(null, t, n);
								break e;
							}
						}
						throw t = fe(e) || e, Error(a(306, t, ""));
					}
				}
				return t;
			case 0: return h_(e, t, t.type, t.pendingProps, n);
			case 1: return r = t.type, i = yg(r, t.pendingProps), __(e, t, r, i, n);
			case 3:
				e: {
					if (Ce(t, t.stateNode.containerInfo), e === null) throw Error(a(387));
					r = t.pendingProps;
					var o = t.memoizedState;
					i = o.element, ff(e, t), yf(t, r, null, n);
					var s = t.memoizedState;
					if (r = s.cache, hu(t, td, r), r !== o.cache && vu(t, [td], n, !0), vf(), r = s.element, o.isDehydrated) {
						if (o = {
							element: r,
							isDehydrated: !1,
							cache: s.cache
						}, t.updateQueue.baseState = o, t.memoizedState = o, t.flags & 256) {
							t = v_(e, t, r, n);
							break e;
						}
						if (r !== i) {
							i = pl(Error(a(424)), t), du(i), t = v_(e, t, r, n);
							break e;
						}
						for (e = (e = t.stateNode.containerInfo).nodeType === 9 ? e.body : e.nodeName === "HTML" ? e.ownerDocument.body : e, B = nx(e.firstChild), tu = t, V = !0, nu = null, ru = !0, n = lf(t, null, r, n), t.child = n; n;) n.flags = n.flags & -3 | 0x8001000, n = n.sibling;
					} else {
						if (lu(), r === i) {
							t = o1(e, t, n);
							break e;
						}
						i_(e, t, r, n);
					}
					t = t.child;
				}
				return t;
			case 26: return m_(e, t), e === null ? (n = gx(t.type, null, t.pendingProps, null)) ? t.memoizedState = n : V || (t.stateNode = ob(t.type, t.pendingProps, xe.current, t)) : t.memoizedState = gx(t.type, e.memoizedProps, t.pendingProps, e.memoizedState), null;
			case 27: return Te(t), e === null && V && (r = t.stateNode = sx(t.type, t.pendingProps, xe.current), tu = t, ru = !0, i = B, hb(t.type) ? (rx = i, B = nx(r.firstChild)) : B = i), i_(e, t, t.pendingProps.children, n), m_(e, t), e === null && (t.flags |= 4194304), t.child;
			case 5: return e === null && V && ((i = r = B) && ((r = C8(r, t.type, t.pendingProps, ru)) === null ? i = !1 : (t.stateNode = r, tu = t, B = nx(r.firstChild), ru = !1, i = !0)), i || au(t)), Te(t), i = t.type, o = t.pendingProps, s = e === null ? null : e.memoizedProps, r = o.children, sb(i, o) ? r = null : s !== null && sb(i, s) && (t.flags |= 32), t.memoizedState !== null && (i = Sp(e, t, Tp, null, null, n), _5._currentValue = i), m_(e, t), i_(e, t, r, n), t.child;
			case 6: return e === null && V && ((e = n = B) && ((n = w8(n, t.pendingProps, ru)) === null ? e = !1 : (t.stateNode = n, tu = t, B = null, e = !0)), e || au(t)), null;
			case 13: return S_(e, t, n);
			case 4: return Ce(t, t.stateNode.containerInfo), r = t.pendingProps, e === null ? t.child = cf(t, null, r, n) : i_(e, t, r, n), t.child;
			case 11: return a_(e, t, t.type, t.pendingProps, n);
			case 7: return r = t.pendingProps, m_(e, t), i_(e, t, r, n), t.child;
			case 8:
			case 12: return i_(e, t, t.pendingProps.children, n), t.child;
			case 10: return a1(e, t, n);
			case 9: return i = t.type._context, r = t.pendingProps.children, xu(t), i = Su(i), r = r(i), t.flags |= 1, i_(e, t, r, n), t.child;
			case 14: return o_(e, t, t.type, t.pendingProps, n);
			case 15: return s_(e, t, t.type, t.pendingProps, n);
			case 19: return i1(e, t, n);
			case 31: return p_(e, t, n);
			case 22: return c_(e, t, n, t.pendingProps);
			case 24: return xu(t), r = Su(td), e === null ? ((i = hd()) === null && (i = q, o = nd(), i.pooledCache = o, o.refCount++, o !== null && (i.pooledCacheLanes |= n), i = o), t.memoizedState = {
				parent: r,
				cache: i
			}, df(t), hu(t, td, i)) : ((e.lanes & n) !== 0 && (ff(e, t), yf(t, null, null, n), vf()), i = e.memoizedState, o = t.memoizedState, i.parent === r ? (r = o.cache, hu(t, td, r), r !== i.cache && vu(t, [td], n, !0)) : (i = {
				parent: r,
				cache: r
			}, t.memoizedState = i, t.lanes === 0 && (t.memoizedState = t.updateQueue.baseState = i), hu(t, td, r))), i_(e, t, t.pendingProps.children, n), t.child;
			case 30: return t.stateNode === null && (t.stateNode = {
				autoName: null,
				paired: null,
				clones: null,
				ref: null
			}), (r = t.pendingProps).name != null && r.name !== "auto" ? t.flags |= e === null ? 18882560 : 18874368 : V && Tl(t), e !== null && e.memoizedProps.name !== r.name ? t.flags |= 4194816 : m_(e, t), i_(e, t, r.children, n), t.child;
			case 29: throw t.pendingProps;
		}
		throw Error(a(156, t.tag));
	}
	function u1(e) {
		e.flags |= 4;
	}
	function d1(e, t, n, r, i) {
		var a;
		if ((a = !!(e.mode & 32)) && (a = n === null ? i5(t, r) : i5(t, r) && (r.src !== n.src || r.srcSet !== n.srcSet)), a) {
			if (e.flags |= 16777216, (i & 335544128) === i) {
				if (e.stateNode.complete) e.flags |= 8192;
				else if (p4()) e.flags |= 8192;
				else throw Td = xd, yd;
			}
		} else e.flags &= -16777217;
	}
	function f1(e, t) {
		if (t.type !== "stylesheet" || t.state.loading & 4) e.flags &= -16777217;
		else if (e.flags |= 16777216, !a5(t)) {
			if (p4()) e.flags |= 8192;
			else throw Td = xd, yd;
		}
	}
	function p1(e, t) {
		t !== null && (e.flags |= 4), e.flags & 16384 && (t = e.tag === 22 ? 536870912 : sn(), e.lanes |= t, s2 |= t);
	}
	function m1(e, t) {
		if (!V) switch (e.tailMode) {
			case "visible": break;
			case "collapsed":
				for (var n = e.tail, r = null; n !== null;) n.alternate !== null && (r = n), n = n.sibling;
				r === null ? t || e.tail === null ? e.tail = null : e.tail.sibling = null : r.sibling = null;
				break;
			default:
				for (t = e.tail, n = null; t !== null;) t.alternate !== null && (n = t), t = t.sibling;
				n === null ? e.tail = null : n.sibling = null;
		}
	}
	function W(e) {
		var t = e.alternate !== null && e.alternate.child === e.child, n = 0, r = 0;
		if (t) for (var i = e.child; i !== null;) n |= i.lanes | i.childLanes, r |= i.subtreeFlags & 0x47f00000, r |= i.flags & 0x47f00000, i.return = e, i = i.sibling;
		else for (i = e.child; i !== null;) n |= i.lanes | i.childLanes, r |= i.subtreeFlags, r |= i.flags, i.return = e, i = i.sibling;
		return e.subtreeFlags |= r, e.childLanes = n, t;
	}
	function h1(e, t, n) {
		var r = t.pendingProps;
		switch (El(t), t.tag) {
			case 16:
			case 15:
			case 0:
			case 11:
			case 7:
			case 8:
			case 12:
			case 9:
			case 14:
			case 1: return W(t), null;
			case 3: return n = t.stateNode, r = null, e !== null && (r = e.memoizedState.cache), t.memoizedState.cache !== r && (t.flags |= 2048), gu(td), we(), n.pendingContext && (n.context = n.pendingContext, n.pendingContext = null), (e === null || e.child === null) && (cu(t) ? u1(t) : e === null || e.memoizedState.isDehydrated && !(t.flags & 256) || (t.flags |= 1024, uu())), W(t), null;
			case 26:
				var i = t.type, o = t.memoizedState;
				return e === null ? (u1(t), o === null ? (W(t), d1(t, i, null, r, n)) : (W(t), f1(t, o))) : o ? o === e.memoizedState ? (W(t), t.flags &= -16777217) : (u1(t), W(t), f1(t, o)) : ((e = e.memoizedProps) !== r && u1(t), W(t), d1(t, i, e, r, n)), null;
			case 27:
				if (Ee(t), n = xe.current, i = t.type, e !== null && t.stateNode != null) e.memoizedProps !== r && u1(t);
				else {
					if (!r) {
						if (t.stateNode === null) throw Error(a(166));
						return W(t), t.subtreeFlags &= -33554433, null;
					}
					e = ye.current, cu(t) ? ou(t, e) : (e = sx(i, r, n), t.stateNode = e, u1(t));
				}
				return W(t), t.subtreeFlags &= -33554433, null;
			case 5:
				if (Ee(t), i = t.type, e !== null && t.stateNode != null) e.memoizedProps !== r && u1(t);
				else {
					if (!r) {
						if (t.stateNode === null) throw Error(a(166));
						return W(t), t.subtreeFlags &= -33554433, null;
					}
					if (o = ye.current, cu(t)) ou(t, o);
					else {
						var s = rb(xe.current);
						switch (o) {
							case 1:
								o = s.createElementNS("http://www.w3.org/2000/svg", i);
								break;
							case 2:
								o = s.createElementNS("http://www.w3.org/1998/Math/MathML", i);
								break;
							default: switch (i) {
								case "svg":
									o = s.createElementNS("http://www.w3.org/2000/svg", i);
									break;
								case "math":
									o = s.createElementNS("http://www.w3.org/1998/Math/MathML", i);
									break;
								case "script":
									o = s.createElement("div"), o.innerHTML = "<script><\/script>", o = o.removeChild(o.firstChild);
									break;
								case "select":
									o = typeof r.is == "string" ? s.createElement("select", { is: r.is }) : s.createElement("select"), r.multiple ? o.multiple = !0 : r.size && (o.size = r.size);
									break;
								default: o = typeof r.is == "string" ? s.createElement(i, { is: r.is }) : s.createElement(i);
							}
						}
						o[xn] = t, o[Sn] = r;
						e: for (s = t.child; s !== null;) {
							if (s.tag === 5 || s.tag === 6) o.appendChild(s.stateNode);
							else if (s.tag !== 4 && s.tag !== 27 && s.child !== null) {
								s.child.return = s, s = s.child;
								continue;
							}
							if (s === t) break;
							for (; s.sibling === null;) {
								if (s.return === null || s.return === t) break e;
								s = s.return;
							}
							s.sibling.return = s.return, s = s.sibling;
						}
						switch (t.stateNode = o, C6(o, i, r), i) {
							case "button":
							case "input":
							case "select":
							case "textarea":
								r = !!r.autoFocus;
								break;
							case "img":
								r = !0;
								break;
							default: r = !1;
						}
						r && u1(t);
					}
				}
				return W(t), t.subtreeFlags &= -33554433, d1(t, t.type, e === null ? null : e.memoizedProps, t.pendingProps, n), null;
			case 6:
				if (e && t.stateNode != null) e.memoizedProps !== r && u1(t);
				else {
					if (typeof r != "string" && t.stateNode === null) throw Error(a(166));
					if (e = xe.current, cu(t)) {
						if (e = t.stateNode, n = t.memoizedProps, r = null, (i = tu) !== null) switch (i.tag) {
							case 27:
							case 5: r = i.memoizedProps;
						}
						e[xn] = t, (e = !!(e.nodeValue === n || r !== null && !0 === r.suppressHydrationWarning || x6(e.nodeValue, n))) || au(t, !0);
					} else e = rb(e).createTextNode(r), e[xn] = t, t.stateNode = e;
				}
				return W(t), null;
			case 31:
				if (n = t.memoizedState, e === null || e.memoizedState !== null) {
					if (r = cu(t), n !== null) {
						if (e === null) {
							if (!r) throw Error(a(318));
							if (e = t.memoizedState, !(e = e === null ? null : e.dehydrated)) throw Error(a(557));
							e[xn] = t;
						} else lu(), !(t.flags & 128) && (t.memoizedState = null), t.flags |= 4;
						W(t), e = !1;
					} else n = uu(), e !== null && e.memoizedState !== null && (e.memoizedState.hydrationErrors = n), e = !0;
					if (!e) return t.flags & 256 ? (op(t), t) : (op(t), null);
					if (t.flags & 128) throw Error(a(558));
				}
				return W(t), null;
			case 13:
				if (r = t.memoizedState, e === null || e.memoizedState !== null && e.memoizedState.dehydrated !== null) {
					if (i = cu(t), r !== null && r.dehydrated !== null) {
						if (e === null) {
							if (!i) throw Error(a(318));
							if (i = t.memoizedState, !(i = i === null ? null : i.dehydrated)) throw Error(a(317));
							i[xn] = t;
						} else lu(), !(t.flags & 128) && (t.memoizedState = null), t.flags |= 4;
						W(t), i = !1;
					} else i = uu(), e !== null && e.memoizedState !== null && (e.memoizedState.hydrationErrors = i), i = !0;
					if (!i) return t.flags & 256 ? (op(t), t) : (op(t), null);
				}
				return op(t), t.flags & 128 ? (t.lanes = n, t) : (n = r !== null, e = e !== null && e.memoizedState !== null, n && (r = t.child, i = null, r.alternate !== null && r.alternate.memoizedState !== null && r.alternate.memoizedState.cachePool !== null && (i = r.alternate.memoizedState.cachePool.pool), o = null, r.memoizedState !== null && r.memoizedState.cachePool !== null && (o = r.memoizedState.cachePool.pool), o !== i && (r.flags |= 2048)), n !== e && n && (t.child.flags |= 8192), p1(t, t.updateQueue), W(t), null);
			case 4: return we(), e === null && d6(t.stateNode.containerInfo), t.flags |= 67108864, W(t), null;
			case 10: return gu(t.type), W(t), null;
			case 19:
				if (lp(t), (r = t.memoizedState) === null) return W(t), null;
				if (i = !!(t.flags & 128), (o = r.rendering) === null) {
					if (i) m1(r, !1);
					else {
						if (n2 !== 0 || e !== null && e.flags & 128) for (e = t.child; e !== null;) {
							if ((o = up(e)) !== null) {
								for (t.flags |= 128, m1(r, !1), e = o.updateQueue, t.updateQueue = e, p1(t, e), t.subtreeFlags = 0, e = n, n = t.child; n !== null;) ol(n, e), n = n.sibling;
								return cp(t, sp.current & 1 | 2), V && Cl(t, r.treeForkCount), t.child;
							}
							e = e.sibling;
						}
						r.tail !== null && dt() > p2 && (t.flags |= 128, i = !0, m1(r, !1), t.lanes = 4194304);
					}
				} else {
					if (!i) {
						if ((e = up(o)) !== null) {
							if (t.flags |= 128, i = !0, e = e.updateQueue, t.updateQueue = e, p1(t, e), m1(r, !0), r.tail === null && r.tailMode !== "collapsed" && r.tailMode !== "visible" && !o.alternate && !V) return W(t), null;
						} else 2 * dt() - r.renderingStartTime > p2 && n !== 536870912 && (t.flags |= 128, i = !0, m1(r, !1), t.lanes = 4194304);
					}
					r.isBackwards ? (o.sibling = t.child, t.child = o) : ((e = r.last) === null ? t.child = o : e.sibling = o, r.last = o);
				}
				if (r.tail !== null) {
					e = r.tail;
					e: {
						for (n = e; n !== null;) {
							if (n.alternate !== null) {
								n = !1;
								break e;
							}
							n = n.sibling;
						}
						n = !0;
					}
					return r.rendering = e, r.tail = e.sibling, r.renderingStartTime = dt(), e.sibling = null, o = sp.current, o = i ? o & 1 | 2 : o & 1, r.tailMode === "visible" || r.tailMode === "collapsed" || !n || V ? cp(t, o) : (n = o, I(ep, t), I(sp, n), tp === null && (tp = t)), V && Cl(t, r.treeForkCount), e;
				}
				return W(t), null;
			case 22:
			case 23: return op(t), Ef(), r = t.memoizedState !== null, e === null ? r && (t.flags |= 8192) : e.memoizedState !== null !== r && (t.flags |= 8192), r ? n & 536870912 && !(t.flags & 128) && (W(t), t.subtreeFlags & 6 && (t.flags |= 8192)) : W(t), (n = t.updateQueue) !== null && p1(t, n.retryQueue), n = null, e !== null && e.memoizedState !== null && e.memoizedState.cachePool !== null && (n = e.memoizedState.cachePool.pool), r = null, t.memoizedState !== null && t.memoizedState.cachePool !== null && (r = t.memoizedState.cachePool.pool), r !== n && (t.flags |= 2048), e !== null && ve(md), null;
			case 24: return n = null, e !== null && (n = e.memoizedState.cache), t.memoizedState.cache !== n && (t.flags |= 2048), gu(td), W(t), null;
			case 25: return null;
			case 30: return t.flags |= 33554432, W(t), null;
		}
		throw Error(a(156, t.tag));
	}
	function g1(e, t) {
		switch (El(t), t.tag) {
			case 1: return (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 3: return gu(td), we(), (e = t.flags) & 65536 && !(e & 128) ? (t.flags = e & -65537 | 128, t) : null;
			case 26:
			case 27:
			case 5: return Ee(t), null;
			case 31:
				if (t.memoizedState !== null) {
					if (op(t), t.alternate === null) throw Error(a(340));
					lu();
				}
				return (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 13:
				if (op(t), (e = t.memoizedState) !== null && e.dehydrated !== null) {
					if (t.alternate === null) throw Error(a(340));
					lu();
				}
				return (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 19: return lp(t), (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, (e = t.memoizedState) !== null && (e.rendering = null, e.tail = null), t.flags |= 4, t) : null;
			case 4: return we(), null;
			case 10: return gu(t.type), null;
			case 22:
			case 23: return op(t), Ef(), e !== null && ve(md), (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 24: return gu(td), null;
			default: return null;
		}
	}
	function _1(e, t) {
		switch (El(t), t.tag) {
			case 3:
				gu(td), we();
				break;
			case 26:
			case 27:
			case 5:
				Ee(t);
				break;
			case 4:
				we();
				break;
			case 31:
				t.memoizedState !== null && op(t);
				break;
			case 13:
				op(t);
				break;
			case 19:
				lp(t);
				break;
			case 10:
				gu(t.type);
				break;
			case 22:
			case 23:
				op(t), Ef(), e !== null && ve(md);
				break;
			case 24: gu(td);
		}
	}
	function v1(e, t) {
		try {
			var n = t.updateQueue, r = n === null ? null : n.lastEffect;
			if (r !== null) {
				var i = r.next;
				n = i;
				do {
					if ((n.tag & e) === e) {
						r = void 0;
						var a = n.create, o = n.inst;
						r = a(), o.destroy = r;
					}
					n = n.next;
				} while (n !== i);
			}
		} catch (e) {
			Z(t, t.return, e);
		}
	}
	function y1(e, t, n) {
		try {
			var r = t.updateQueue, i = r === null ? null : r.lastEffect;
			if (i !== null) {
				var a = i.next;
				r = a;
				do {
					if ((r.tag & e) === e) {
						var o = r.inst, s = o.destroy;
						if (s !== void 0) {
							o.destroy = void 0, i = t;
							var c = n, l = s;
							try {
								l();
							} catch (e) {
								Z(i, c, e);
							}
						}
					}
					r = r.next;
				} while (r !== a);
			}
		} catch (e) {
			Z(t, t.return, e);
		}
	}
	function b1(e) {
		var t = e.updateQueue;
		if (t !== null) {
			var n = e.stateNode;
			try {
				xf(t, n);
			} catch (t) {
				Z(e, e.return, t);
			}
		}
	}
	function x1(e, t, n) {
		n.props = yg(e.type, e.memoizedProps), n.state = e.memoizedState;
		try {
			n.componentWillUnmount();
		} catch (n) {
			Z(e, t, n);
		}
	}
	function S1(e, t) {
		try {
			var n = e.ref;
			if (n !== null) {
				switch (e.tag) {
					case 26:
					case 27:
					case 5:
						var r = e.stateNode;
						break;
					case 30:
						var i = e.stateNode, a = hc(e.memoizedProps, i);
						(i.ref === null || i.ref.name !== a) && (i.ref = e8(a)), r = i.ref;
						break;
					case 7:
						if (e.stateNode === null) {
							var o = new t8(e);
							f(e.child, !1, v8, o, void 0, void 0), e.stateNode = o;
						}
						r = e.stateNode;
						break;
					default: r = e.stateNode;
				}
				typeof n == "function" ? e.refCleanup = n(r) : n.current = r;
			}
		} catch (n) {
			Z(e, t, n);
		}
	}
	function C1(e, t) {
		var n = e.ref, r = e.refCleanup;
		if (n !== null) {
			if (typeof r == "function") try {
				r();
			} catch (n) {
				Z(e, t, n);
			} finally {
				e.refCleanup = null, (e = e.alternate) != null && (e.refCleanup = null);
			}
			else if (typeof n == "function") try {
				n(null);
			} catch (n) {
				Z(e, t, n);
			}
			else n.current = null;
		}
	}
	function w1(e, t) {
		if ((e.tag === 5 || e.tag === 27 || e.tag === 6) && e.alternate === null && t !== null) for (var n = 0; n < t.length; n++) b8(e.stateNode, t[n]);
	}
	function T1(e) {
		for (var t = e.return; t !== null && (t0(t) && b8(e.stateNode, t.stateNode), !e0(t));) t = t.return;
	}
	function E1(e) {
		for (var t = e.return; t !== null && (t0(t) && x8(e.stateNode, t.stateNode), !e0(t));) t = t.return;
	}
	function e0(e) {
		return e.tag === 5 || e.tag === 3 || e.tag === 27;
	}
	function t0(e) {
		return e && e.tag === 7 && e.stateNode !== null;
	}
	function n0(e) {
		var t = e.type, n = e.memoizedProps, r = e.stateNode;
		try {
			switch (t) {
				case "button":
				case "input":
				case "select":
				case "textarea":
					n.autoFocus && r.focus();
					break;
				case "img": n.src ? r.src = n.src : n.srcSet && (r.srcset = n.srcSet);
			}
		} catch (t) {
			Z(e, e.return, t);
		}
	}
	function r0(e, t, n) {
		try {
			var r = e.stateNode;
			T6(r, e.type, n, t), r[Sn] = t;
		} catch (t) {
			Z(e, e.return, t);
		}
	}
	function i0(e) {
		return e.tag === 5 || e.tag === 3 || e.tag === 26 || e.tag === 27 && hb(e.type) || e.tag === 4;
	}
	function a0(e) {
		e: for (;;) {
			for (; e.sibling === null;) {
				if (e.return === null || i0(e.return)) return null;
				e = e.return;
			}
			for (e.sibling.return = e.return, e = e.sibling; e.tag !== 5 && e.tag !== 6 && e.tag !== 18;) {
				if (e.tag === 27 && hb(e.type) || e.flags & 2 || e.child === null || e.tag === 4) continue e;
				e.child.return = e, e = e.child;
			}
			if (!(e.flags & 2)) return e.stateNode;
		}
	}
	function o0(e, t, n, r) {
		var i = e.tag;
		if (i === 5 || i === 6) i = e.stateNode, t ? (n.nodeType === 9 ? n.body : n.nodeName === "HTML" ? n.ownerDocument.body : n).insertBefore(i, t) : ((t = n.nodeType === 9 ? n.body : n.nodeName === "HTML" ? n.ownerDocument.body : n).appendChild(i), (n = n._reactRootContainer) != null || t.onclick !== null || (t.onclick = gi)), w1(e, r), z = !0;
		else if (i !== 4 && (i === 27 && (w1(e, r), r = null, hb(e.type) && (n = e.stateNode, t = null)), (e = e.child) !== null)) for (o0(e, t, n, r), e = e.sibling; e !== null;) o0(e, t, n, r), e = e.sibling;
	}
	function s0(e, t, n, r) {
		var i = e.tag;
		if (i === 5 || i === 6) i = e.stateNode, t ? n.insertBefore(i, t) : n.appendChild(i), w1(e, r), z = !0;
		else if (i !== 4 && (i === 27 && (w1(e, r), r = null, hb(e.type) && (n = e.stateNode)), (e = e.child) !== null)) for (s0(e, t, n, r), e = e.sibling; e !== null;) s0(e, t, n, r), e = e.sibling;
	}
	function c0(e) {
		var t = e.stateNode, n = e.memoizedProps;
		try {
			for (var r = e.type, i = t.attributes; i.length;) t.removeAttributeNode(i[0]);
			C6(t, r, n), t[xn] = e, t[Sn] = n;
		} catch (t) {
			Z(e, e.return, t);
		}
	}
	var l0 = !1, u0 = null;
	function d0(e) {
		(e.tag === 30 || e.subtreeFlags & 33554432) && (l0 = !0);
	}
	var f0 = null;
	function p0() {
		var e = f0;
		return f0 = null, e;
	}
	var m0 = 0;
	function h0(e, t, n, r, i) {
		return m0 = 0, g0(e.child, t, n, r, i);
	}
	function g0(e, t, n, r, i) {
		for (var a = !1; e !== null;) {
			if (e.tag === 5) {
				var o = e.stateNode;
				if (r !== null) {
					var s = xb(o);
					r.push(s), s.view && (a = !0);
				} else a || xb(o).view && (a = !0);
				l0 = !0, vb(o, m0 === 0 ? t : t + "_" + m0, n), m0++;
			} else e.tag === 22 && e.memoizedState !== null || e.tag === 30 && i || g0(e.child, t, n, r, i) && (a = !0);
			e = e.sibling;
		}
		return a;
	}
	function _0(e, t) {
		for (; e !== null;) e.tag === 5 ? yb(e.stateNode, e.memoizedProps) : e.tag === 22 && e.memoizedState !== null || e.tag === 30 && t || _0(e.child, t), e = e.sibling;
	}
	function v0(e) {
		if (e.subtreeFlags & 18874368) for (e = e.child; e !== null;) {
			if ((e.tag !== 22 || e.memoizedState === null) && (v0(e), e.tag === 30 && e.flags & 18874368 && e.stateNode.paired)) {
				var t = e.memoizedProps;
				if (t.name == null || t.name === "auto") throw Error(a(544));
				var n = t.name;
				(t = _c(t.default, t.share)) !== "none" && (h0(e, n, t, null, !1) || _0(e.child, !1));
			}
			e = e.sibling;
		}
	}
	function y0(e, t) {
		if (e.tag === 30) {
			var n = e.stateNode, r = e.memoizedProps, i = hc(r, n), a = _c(r.default, n.paired ? r.share : r.enter);
			a === "none" ? v0(e) : h0(e, i, a, null, !1) ? (v0(e), n.paired || t || r4(e, r.onEnter)) : _0(e.child, !1);
		} else if (e.subtreeFlags & 33554432) for (e = e.child; e !== null;) y0(e, t), e = e.sibling;
		else v0(e);
	}
	function b0(e) {
		if (u0 !== null && u0.size !== 0) {
			var t = u0;
			if (e.subtreeFlags & 18874368) for (e = e.child; e !== null;) {
				if (e.tag !== 22 || e.memoizedState === null) {
					if (e.tag === 30 && e.flags & 18874368) {
						var n = e.memoizedProps, r = n.name;
						if (r != null && r !== "auto") {
							var i = t.get(r);
							if (i !== void 0) {
								var a = _c(n.default, n.share);
								if (a !== "none" && (h0(e, r, a, null, !1) ? (a = e.stateNode, i.paired = a, a.paired = i, r4(e, n.onShare)) : _0(e.child, !1)), t.delete(r), t.size === 0) break;
							}
						}
					}
					b0(e);
				}
				e = e.sibling;
			}
		}
	}
	function x0(e) {
		if (e.tag === 30) {
			var t = e.memoizedProps, n = hc(t, e.stateNode), r = u0 === null ? void 0 : u0.get(n), i = _c(t.default, r === void 0 ? t.exit : t.share);
			i !== "none" && (h0(e, n, i, null, !1) ? r === void 0 ? r4(e, t.onExit) : (i = e.stateNode, r.paired = i, i.paired = r, u0.delete(n), r4(e, t.onShare)) : _0(e.child, !1)), u0 !== null && b0(e);
		} else if (e.subtreeFlags & 33554432) for (e = e.child; e !== null;) x0(e), e = e.sibling;
		else u0 !== null && b0(e);
	}
	function S0(e) {
		for (e = e.child; e !== null;) {
			if (e.tag === 30) {
				var t = e.memoizedProps, n = hc(t, e.stateNode);
				t = _c(t.default, t.update), e.flags &= -5, t !== "none" && h0(e, n, t, e.memoizedState = [], !1);
			} else e.subtreeFlags & 33554432 && S0(e);
			e = e.sibling;
		}
	}
	function C0(e) {
		if (e.subtreeFlags & 18874368) for (e = e.child; e !== null;) {
			if (e.tag !== 22 || e.memoizedState === null) {
				if (e.tag === 30 && e.flags & 18874368) {
					var t = e.stateNode;
					t.paired !== null && (t.paired = null, _0(e.child, !1));
				}
				C0(e);
			}
			e = e.sibling;
		}
	}
	function w0(e) {
		if (e.tag === 30) e.stateNode.paired = null, _0(e.child, !1), C0(e);
		else if (e.subtreeFlags & 33554432) for (e = e.child; e !== null;) w0(e), e = e.sibling;
		else C0(e);
	}
	function T0(e) {
		for (e = e.child; e !== null;) e.tag === 30 ? _0(e.child, !1) : e.subtreeFlags & 33554432 && T0(e), e = e.sibling;
	}
	function E0(e, t, n, r, i, a, o) {
		for (var s = !1; t !== null;) {
			if (t.tag === 5) {
				var c = t.stateNode;
				if (a !== null && m0 < a.length) {
					var l = a[m0], u = xb(c);
					(l.view || u.view) && (s = !0);
					var d;
					if (d = !(e.flags & 4)) {
						if (u.clip) d = !0;
						else {
							d = l.rect;
							var f = u.rect;
							d = d.y !== f.y || d.x !== f.x || d.height !== f.height || d.width !== f.width;
						}
					}
					d && (e.flags |= 4), u.abs ? u = !l.abs : (l = l.rect, u = u.rect, u = l.height !== u.height || l.width !== u.width), u && (e.flags |= 32);
				} else e.flags |= 32;
				e.flags & 4 && vb(c, m0 === 0 ? n : n + "_" + m0, i), s && e.flags & 4 || (f0 === null && (f0 = []), f0.push(c, m0 === 0 ? r : r + "_" + m0, t.memoizedProps)), m0++;
			} else (t.tag !== 22 || t.memoizedState === null) && (t.tag === 30 && o ? e.flags |= t.flags & 32 : E0(e, t.child, n, r, i, a, o) && (s = !0));
			t = t.sibling;
		}
		return s;
	}
	function ev(e, t) {
		for (e = e.child; e !== null;) {
			if (e.tag === 30) {
				var n = e.memoizedProps, r = e.stateNode, i = hc(n, r), a = _c(n.default, n.update);
				if (t) {
					r = r.clones;
					var o = r === null ? null : r.map(Sb);
				} else o = e.memoizedState, e.memoizedState = null;
				r = e;
				var s = e.child;
				m0 = 0, i = E0(r, s, i, i, a, o, !1), e.flags & 4 && i && (t || r4(e, n.onUpdate));
			} else e.subtreeFlags & 33554432 && ev(e, t);
			e = e.sibling;
		}
	}
	var tv = !1, G = !1, nv = !1, rv = !1, iv = typeof WeakSet == "function" ? WeakSet : Set, av = null, ov = !1, sv = !1, cv = !1, lv = !1;
	function uv(e, t, n) {
		if (e = e.containerInfo, tb = T5, e = vs(e), ys(e)) {
			if ("selectionStart" in e) var r = {
				start: e.selectionStart,
				end: e.selectionEnd
			};
			else e: {
				r = (r = e.ownerDocument) && r.defaultView || window;
				var i = r.getSelection && r.getSelection();
				if (i && i.rangeCount !== 0) {
					r = i.anchorNode;
					var a = i.anchorOffset, o = i.focusNode;
					i = i.focusOffset;
					try {
						r.nodeType, o.nodeType;
					} catch {
						r = null;
						break e;
					}
					var s = 0, c = -1, l = -1, u = 0, d = 0, f = e, p = null;
					t: for (;;) {
						for (var m; f !== r || a !== 0 && f.nodeType !== 3 || (c = s + a), f !== o || i !== 0 && f.nodeType !== 3 || (l = s + i), f.nodeType === 3 && (s += f.nodeValue.length), (m = f.firstChild) !== null;) p = f, f = m;
						for (;;) {
							if (f === e) break t;
							if (p === r && ++u === a && (c = s), p === o && ++d === i && (l = s), (m = f.nextSibling) !== null) break;
							f = p, p = f.parentNode;
						}
						f = m;
					}
					r = c === -1 || l === -1 ? null : {
						start: c,
						end: l
					};
				} else r = null;
			}
			r ||= {
				start: 0,
				end: 0
			};
		} else r = null;
		for (nb = {
			focusedElem: e,
			selectionRange: r
		}, T5 = !1, n = (n & 335544064) === n, av = t, t = n ? 9270 : 1024; av !== null;) {
			if (e = av, n && (r = e.deletions) !== null) for (a = 0; a < r.length; a++) n && x0(r[a]);
			if (e.alternate === null && e.flags & 2) n && d0(e), dv(n);
			else {
				if (e.tag === 22) {
					if (r = e.alternate, e.memoizedState !== null) {
						r !== null && r.memoizedState === null && n && x0(r), dv(n);
						continue;
					}
					if (r !== null && r.memoizedState !== null) {
						n && d0(e), dv(n);
						continue;
					}
				}
				r = e.child, (e.subtreeFlags & t) !== 0 && r !== null ? (r.return = e, av = r) : (n && S0(e), dv(n));
			}
		}
		u0 = null;
	}
	function dv(e) {
		for (; av !== null;) {
			var t = av, n = e, r = t.alternate, i = t.flags;
			switch (t.tag) {
				case 0:
				case 11:
				case 15: break;
				case 1:
					if (i & 1024 && r !== null) {
						n = void 0, i = r.memoizedProps, r = r.memoizedState;
						var o = t.stateNode;
						try {
							var s = yg(t.type, i);
							n = o.getSnapshotBeforeUpdate(s, r), o.__reactInternalSnapshotBeforeUpdate = n;
						} catch (e) {
							Z(t, t.return, e);
						}
					}
					break;
				case 3:
					if (i & 1024) {
						if (r = t.stateNode.containerInfo, (n = r.nodeType) === 9) S8(r);
						else if (n === 1) switch (r.nodeName) {
							case "HEAD":
							case "HTML":
							case "BODY":
								S8(r);
								break;
							default: r.textContent = "";
						}
					}
					break;
				case 5:
				case 26:
				case 27:
				case 6:
				case 4:
				case 17: break;
				case 30:
					n && r !== null && (n = hc(r.memoizedProps, r.stateNode), i = t.memoizedProps, (i = _c(i.default, i.update)) !== "none" && h0(r, n, i, r.memoizedState = [], !0));
					break;
				default: if (i & 1024) throw Error(a(163));
			}
			if ((r = t.sibling) !== null) {
				r.return = t.return, av = r;
				break;
			}
			av = t.return;
		}
	}
	function fv(e, t, n) {
		var r = n.flags;
		switch (n.tag) {
			case 0:
			case 11:
			case 15:
				ay(e, n), r & 4 && v1(5, n);
				break;
			case 1:
				if (ay(e, n), r & 4) {
					if (e = n.stateNode, t === null) try {
						e.componentDidMount();
					} catch (e) {
						Z(n, n.return, e);
					}
					else {
						var i = yg(n.type, t.memoizedProps);
						t = t.memoizedState;
						try {
							e.componentDidUpdate(i, t, e.__reactInternalSnapshotBeforeUpdate);
						} catch (e) {
							Z(n, n.return, e);
						}
					}
				}
				r & 64 && b1(n), r & 512 && S1(n, n.return);
				break;
			case 3:
				if (ay(e, n), r & 64 && (e = n.updateQueue) !== null) {
					if (t = null, n.child !== null) switch (n.child.tag) {
						case 27:
						case 5:
						case 1: t = n.child.stateNode;
					}
					try {
						xf(e, t);
					} catch (e) {
						Z(n, n.return, e);
					}
				}
				break;
			case 27: t === null && r & 4 && c0(n);
			case 26:
			case 5:
				ay(e, n), t === null && r & 4 && n0(n), r & 512 && S1(n, n.return);
				break;
			case 12:
				ay(e, n);
				break;
			case 31:
				ay(e, n), r & 4 && xv(e, n);
				break;
			case 13:
				ay(e, n), r & 4 && Sv(e, n), r & 64 && (e = n.memoizedState) !== null && (e = e.dehydrated) !== null && (n = p3.bind(null, n), tx(e, n));
				break;
			case 22:
				if (!(r = n.memoizedState !== null || tv)) {
					var a = t !== null && t.memoizedState !== null || G;
					t = tv, i = G, tv = r, (G = a) && !i ? (r = 2, n.subtreeFlags & 8772 && (r |= 1), sy(e, n, r)) : ay(e, n), tv = t, G = i;
				}
				break;
			case 30:
				ay(e, n), r & 512 && S1(n, n.return);
				break;
			case 7: r & 512 && S1(n, n.return);
			default: ay(e, n);
		}
	}
	function pv(e, t) {
		for (e = e.child; e !== null;) mv(e, t), e = e.sibling;
	}
	function mv(e, t) {
		switch (e.tag) {
			case 5:
			case 26:
				try {
					var n = e.stateNode;
					if (t) {
						var r = n.style;
						typeof r.setProperty == "function" ? r.setProperty("display", "none", "important") : r.display = "none";
					} else {
						var i = e.stateNode, a = e.memoizedProps.style, o = a != null && a.hasOwnProperty("display") ? a.display : null;
						i.style.display = o == null || typeof o == "boolean" ? "" : ("" + o).trim();
					}
				} catch (t) {
					Z(e, e.return, t);
				}
				hv(e, t);
				break;
			case 6:
				try {
					e.stateNode.nodeValue = t ? "" : e.memoizedProps, z = !0;
				} catch (t) {
					Z(e, e.return, t);
				}
				break;
			case 18:
				try {
					var s = e.stateNode;
					t ? _b(s, !0) : _b(e.stateNode, !1);
				} catch (t) {
					Z(e, e.return, t);
				}
				break;
			case 22:
			case 23:
				e.memoizedState === null && pv(e, t);
				break;
			default: pv(e, t);
		}
	}
	function hv(e, t) {
		if (e.subtreeFlags & 67108864) for (e = e.child; e !== null;) {
			e: {
				var n = e, r = t;
				switch (n.tag) {
					case 4:
						mv(n, r);
						break e;
					case 22:
						n.memoizedState === null && hv(n, r);
						break e;
					default: hv(n, r);
				}
			}
			e = e.sibling;
		}
	}
	function gv(e) {
		var t = e.alternate;
		t !== null && (e.alternate = null, gv(t)), e.child = null, e.deletions = null, e.sibling = null, e.tag === 5 && (t = e.stateNode) !== null && rr(t), e.stateNode = null, e.return = null, e.dependencies = null, e.memoizedProps = null, e.memoizedState = null, e.pendingProps = null, e.stateNode = null, e.updateQueue = null;
	}
	var _v = null, vv = !1;
	function yv(e, t, n) {
		for (n = n.child; n !== null;) bv(e, t, n), n = n.sibling;
	}
	function bv(e, t, n) {
		if (xt && typeof xt.onCommitFiberUnmount == "function") try {
			xt.onCommitFiberUnmount(bt, n);
		} catch {}
		switch (n.tag) {
			case 26:
				G || C1(n, t), yv(e, t, n), n.memoizedState ? n.memoizedState.count-- : n.stateNode && !G && (n = n.stateNode).parentNode.removeChild(n);
				break;
			case 27:
				G || C1(n, t), E1(n);
				var r = _v, i = vv;
				hb(n.type) && (_v = n.stateNode, vv = !1), yv(e, t, n), cx(n.stateNode, n.type, n.memoizedProps), _v = r, vv = i;
				break;
			case 5: G || C1(n, t), E1(n);
			case 6:
				if (n.tag === 6 && E1(n), r = _v, i = vv, _v = null, yv(e, t, n), _v = r, vv = i, _v !== null) {
					if (vv) try {
						(_v.nodeType === 9 ? _v.body : _v.nodeName === "HTML" ? _v.ownerDocument.body : _v).removeChild(n.stateNode), z = !0;
					} catch (e) {
						Z(n, t, e);
					}
					else try {
						_v.removeChild(n.stateNode), z = !0;
					} catch (e) {
						Z(n, t, e);
					}
				}
				break;
			case 18:
				_v !== null && (vv ? (e = _v, gb(e.nodeType === 9 ? e.body : e.nodeName === "HTML" ? e.ownerDocument.body : e, n.stateNode), w7(e)) : gb(_v, n.stateNode));
				break;
			case 4:
				r = _v, i = vv, _v = n.stateNode.containerInfo, vv = !0, yv(e, t, n), _v = r, vv = i;
				break;
			case 0:
			case 11:
			case 14:
			case 15:
				y1(2, n, t), G || y1(4, n, t), yv(e, t, n);
				break;
			case 1:
				G || (C1(n, t), typeof (r = n.stateNode).componentWillUnmount == "function" && x1(n, t, r)), yv(e, t, n);
				break;
			case 21:
				yv(e, t, n);
				break;
			case 22:
				G = (r = G) || n.memoizedState !== null, yv(e, t, n), G = r;
				break;
			case 30:
				C1(n, t), yv(e, t, n);
				break;
			case 7:
				G || C1(n, t), yv(e, t, n);
				break;
			default: yv(e, t, n);
		}
	}
	function xv(e, t) {
		if (t.memoizedState === null && (e = t.alternate) !== null && (e = e.memoizedState) !== null) {
			e = e.dehydrated;
			try {
				w7(e);
			} catch (e) {
				Z(t, t.return, e);
			}
		}
	}
	function Sv(e, t) {
		if (t.memoizedState === null && (e = t.alternate) !== null && (e = e.memoizedState) !== null && (e = e.dehydrated) !== null) try {
			w7(e);
		} catch (e) {
			Z(t, t.return, e);
		}
	}
	function Cv(e) {
		switch (e.tag) {
			case 31:
			case 13:
			case 19:
				var t = e.stateNode;
				return t === null && (t = e.stateNode = new iv()), t;
			case 22: return e = e.stateNode, (t = e._retryCache) === null && (t = e._retryCache = new iv()), t;
			default: throw Error(a(435, e.tag));
		}
	}
	function wv(e, t) {
		var n = Cv(e);
		t.forEach(function(t) {
			if (!n.has(t)) {
				n.add(t);
				var r = m3.bind(null, e, t);
				t.then(r, r);
			}
		});
	}
	function Tv(e, t, n) {
		var r = t.deletions;
		if (r !== null) for (var i = 0; i < r.length; i++) {
			var o = r[i], s = e, c = t, l = c;
			e: for (; l !== null;) {
				switch (l.tag) {
					case 27:
						if (hb(l.type)) {
							_v = l.stateNode, vv = !1;
							break e;
						}
						break;
					case 5:
						_v = l.stateNode, vv = !1;
						break e;
					case 3:
					case 4:
						_v = l.stateNode.containerInfo, vv = !0;
						break e;
				}
				l = l.return;
			}
			if (_v === null) throw Error(a(160));
			bv(s, c, o), _v = null, vv = !1, (s = o.alternate) !== null && (s.return = null), o.return = null;
		}
		if (t.subtreeFlags & 13886) for (t = t.child; t !== null;) ey(t, e, n), t = t.sibling;
	}
	var Ev = null;
	function ey(e, t, n) {
		var r = e.alternate, i = e.flags;
		switch (e.tag) {
			case 0:
			case 11:
			case 14:
			case 15:
				if (i & 4 && (r = e.updateQueue, (r = r === null ? null : r.events) !== null)) for (var o = 0; o < r.length; o++) {
					var s = r[o];
					s.ref.impl = s.nextImpl;
				}
				Tv(t, e, n), ty(e), i & 4 && (y1(3, e, e.return), v1(3, e), y1(5, e, e.return));
				break;
			case 1:
				Tv(t, e, n), ty(e), i & 512 && (G || r === null || C1(r, r.return)), i & 64 && tv && (e = e.updateQueue) !== null && (t = e.callbacks) !== null && (n = e.shared.hiddenCallbacks, e.shared.hiddenCallbacks = n === null ? t : n.concat(t));
				break;
			case 26:
				if (o = Ev, Tv(t, e, n), ty(e), i & 512 && (G || r === null || C1(r, r.return)), i & 4) {
					if (i = r === null ? null : r.memoizedState, n = e.memoizedState, r === null) {
						if (n === null) {
							if (e.stateNode === null) {
								if (tv) e.stateNode = ob(e.type, e.memoizedProps, t.containerInfo, e);
								else {
									e: {
										t = e.type, n = e.memoizedProps, i = o.ownerDocument || o;
										t: switch (t) {
											case "title":
												(!(r = i.getElementsByTagName("title")[0]) || r[tr] || r[xn] || r.namespaceURI === "http://www.w3.org/2000/svg" || r.hasAttribute("itemprop")) && (r = i.createElement(t), i.head.insertBefore(r, i.querySelector("head > title"))), C6(r, t, n), r[xn] = e, cr(r), t = r;
												break e;
											case "link":
												if (o = t5("link", "href", i).get(t + (n.href || ""))) {
													for (s = 0; s < o.length; s++) if ((r = o[s]).getAttribute("href") === (n.href == null || n.href === "" ? null : n.href) && r.getAttribute("rel") === (n.rel == null ? null : n.rel) && r.getAttribute("title") === (n.title == null ? null : n.title) && r.getAttribute("crossorigin") === (n.crossOrigin == null ? null : n.crossOrigin)) {
														o.splice(s, 1);
														break t;
													}
												}
												r = i.createElement(t), C6(r, t, n), i.head.appendChild(r);
												break;
											case "meta":
												if (o = t5("meta", "content", i).get(t + (n.content || ""))) {
													for (s = 0; s < o.length; s++) if ((r = o[s]).getAttribute("content") === (n.content == null ? null : "" + n.content) && r.getAttribute("name") === (n.name == null ? null : n.name) && r.getAttribute("property") === (n.property == null ? null : n.property) && r.getAttribute("http-equiv") === (n.httpEquiv == null ? null : n.httpEquiv) && r.getAttribute("charset") === (n.charSet == null ? null : n.charSet)) {
														o.splice(s, 1);
														break t;
													}
												}
												r = i.createElement(t), C6(r, t, n), i.head.appendChild(r);
												break;
											default: throw Error(a(468, t));
										}
										r[xn] = e, cr(r), t = r;
									}
									e.stateNode = t;
								}
							} else tv || n5(o, e.type, e.stateNode);
						} else e.stateNode = Cx(o, n, e.memoizedProps);
					} else i === n ? n === null && e.stateNode !== null && r0(e, e.memoizedProps, r.memoizedProps) : (i === null ? (t = r.stateNode) === null || G || t.parentNode.removeChild(t) : i.count--, n === null ? tv || n5(o, e.type, e.stateNode) : Cx(o, n, e.memoizedProps));
				}
				break;
			case 27:
				Tv(t, e, n), ty(e), i & 512 && (G || r === null || C1(r, r.return)), r !== null && i & 4 && r0(e, e.memoizedProps, r.memoizedProps);
				break;
			case 5:
				if (o = nv, nv = !1, Tv(t, e, n), nv = o, ty(e), i & 512 && (G || r === null || C1(r, r.return)), e.flags & 32) {
					t = e.stateNode;
					try {
						ci(t, ""), z = !0;
					} catch (t) {
						Z(e, e.return, t);
					}
				}
				i & 4 && e.stateNode != null && (t = e.memoizedProps, r0(e, t, r === null ? t : r.memoizedProps)), i & 1024 && (rv = !0);
				break;
			case 6:
				if (Tv(t, e, n), ty(e), i & 4) {
					if (e.stateNode === null) throw Error(a(162));
					t = e.memoizedProps, n = e.stateNode;
					try {
						n.nodeValue = t, z = !0;
					} catch (t) {
						Z(e, e.return, t);
					}
				}
				break;
			case 3:
				if (z = !1, e5 = null, o = Ev, Ev = fx(t.containerInfo), Tv(t, e, n), Ev = o, ty(e), i & 4 && r !== null && r.memoizedState.isDehydrated) try {
					w7(t.containerInfo);
				} catch (t) {
					Z(e, e.return, t);
				}
				rv && (rv = !1, ny(e)), z = !1;
				break;
			case 4:
				i = nv, nv = tv, r = vr(), o = Ev, Ev = fx(e.stateNode.containerInfo), Tv(t, e, n), ty(e), Ev = o, z && sv && (cv = !0), z = r, nv = i;
				break;
			case 12:
				Tv(t, e, n), ty(e);
				break;
			case 31:
				Tv(t, e, n), ty(e), i & 4 && (t = e.updateQueue) !== null && (e.updateQueue = null, wv(e, t));
				break;
			case 13:
				Tv(t, e, n), ty(e), e.child.flags & 8192 && e.memoizedState !== null != (r !== null && r.memoizedState !== null) && (d2 = dt()), i & 4 && (t = e.updateQueue) !== null && (e.updateQueue = null, wv(e, t));
				break;
			case 22:
				o = e.memoizedState !== null, s = r !== null && r.memoizedState !== null;
				var c = tv, l = G, u = nv;
				tv = c || o, nv = u || o, G = l || s, Tv(t, e, n), G = l, nv = u, tv = c, ty(e), i & 8192 && (t = e.stateNode, t._visibility = o ? t._visibility & -2 : t._visibility | 1, !o || r === null || s || tv || G || (t = s || G, n = tv, r = G, tv = o || tv, G = t, oy(e, 2), tv = n, G = r), !o && nv || pv(e, o)), i & 4 && (t = e.updateQueue) !== null && (n = t.retryQueue) !== null && (t.retryQueue = null, wv(e, n));
				break;
			case 19:
				Tv(t, e, n), ty(e), i & 4 && (t = e.updateQueue) !== null && (e.updateQueue = null, wv(e, t));
				break;
			case 30:
				i & 512 && (G || r === null || C1(r, r.return)), i = vr(), o = sv, s = (n & 335544064) === n, c = e.memoizedProps, sv = s && _c(c.default, c.update) !== "none", Tv(t, e, n), ty(e), s && r !== null && z && (e.flags |= 4), sv = o, z = i;
				break;
			case 21: break;
			case 7: i & 512 && (G || r === null || C1(r, r.return)), r && r.stateNode !== null && (r.stateNode._fragmentFiber = e);
			default: Tv(t, e, n), ty(e);
		}
	}
	function ty(e) {
		var t = e.flags;
		if (t & 2) {
			try {
				for (var n, r = e.return; r !== null;) {
					if (i0(r)) {
						n = r;
						break;
					}
					r = r.return;
				}
				r = null;
				for (var i = e.return; i !== null;) {
					if (t0(i)) {
						var o = i.stateNode;
						r === null ? r = [o] : r.push(o);
					}
					if (e0(i)) break;
					i = i.return;
				}
				var s = r;
				if (n == null) throw Error(a(160));
				switch (n.tag) {
					case 27:
						var c = n.stateNode;
						s0(e, a0(e), c, s);
						break;
					case 5:
						var l = n.stateNode;
						n.flags & 32 && (ci(l, ""), n.flags &= -33), s0(e, a0(e), l, s);
						break;
					case 3:
					case 4:
						var u = n.stateNode.containerInfo;
						o0(e, a0(e), u, s);
						break;
					default: throw Error(a(161));
				}
			} catch (t) {
				Z(e, e.return, t);
			}
			e.flags &= -3;
		}
		t & 4096 && (e.flags &= -4097);
	}
	function ny(e) {
		if (e.subtreeFlags & 1024) for (e = e.child; e !== null;) {
			var t = e;
			ny(t), t.tag === 5 && t.flags & 1024 && (t = t.stateNode, T5 = !0, t.reset(), T5 = !1), e = e.sibling;
		}
	}
	function ry(e, t) {
		if (t.subtreeFlags & 9270) for (t = t.child; t !== null;) iy(t, e), t = t.sibling;
		else ev(t, !1);
	}
	function iy(e, t) {
		var n = e.alternate;
		if (n === null) y0(e, !1);
		else switch (e.tag) {
			case 3:
				if (lv = ov = !1, p0(), ry(t, e), !ov && !cv) {
					if ((e = f0) !== null) for (var r = 0; r < e.length; r += 3) {
						n = e[r];
						var i = e[r + 1];
						yb(n, e[r + 2]), (n = n.ownerDocument.documentElement) !== null && n.animate({
							opacity: [0, 0],
							pointerEvents: ["none", "none"]
						}, {
							duration: 0,
							fill: "forwards",
							pseudoElement: "::view-transition-group(" + i + ")"
						});
					}
					e = t.containerInfo, (e = e.nodeType === 9 ? e.documentElement : e.ownerDocument.documentElement) !== null && e.style.viewTransitionName === "" && (e.style.viewTransitionName = "none", e.animate({
						opacity: [0, 0],
						pointerEvents: ["none", "none"]
					}, {
						duration: 0,
						fill: "forwards",
						pseudoElement: "::view-transition-group(root)"
					}), e.animate({
						width: [0, 0],
						height: [0, 0]
					}, {
						duration: 0,
						fill: "forwards",
						pseudoElement: "::view-transition"
					})), lv = !0;
				}
				f0 = null;
				break;
			case 5:
				ry(t, e);
				break;
			case 4:
				r = ov, ov = !1, ry(t, e), ov && (cv = !0), ov = r;
				break;
			case 22:
				e.memoizedState === null && (n.memoizedState === null ? ry(t, e) : y0(e, !1));
				break;
			case 30:
				r = ov, i = p0(), ov = !1, ry(t, e), ov && (e.flags |= 4);
				var a = e.memoizedProps, o = e.stateNode;
				t = hc(a, o), o = hc(n.memoizedProps, o);
				var s = _c(a.default, a.update);
				s === "none" ? t = !1 : (a = n.memoizedState, n.memoizedState = null, n = e.child, m0 = 0, t = E0(e, n, t, o, s, a, !0), m0 !== (a === null ? 0 : a.length) && (e.flags |= 32)), e.flags & 4 && t ? (r4(e, e.memoizedProps.onUpdate), f0 = i) : i !== null && (i.push.apply(i, f0), f0 = i), ov = e.flags & 32 ? !0 : r;
				break;
			default: ry(t, e);
		}
	}
	function ay(e, t) {
		if (t.subtreeFlags & 8772) for (t = t.child; t !== null;) fv(e, t.alternate, t), t = t.sibling;
	}
	function oy(e, t) {
		for (e = e.child; e !== null;) {
			var n = e, r = t;
			switch (n.tag) {
				case 0:
				case 11:
				case 14:
				case 15:
					y1(4, n, n.return), oy(n, r);
					break;
				case 1:
					C1(n, n.return);
					var i = n.stateNode;
					typeof i.componentWillUnmount == "function" && x1(n, n.return, i), oy(n, r);
					break;
				case 27: r & 2 && cx(n.stateNode, n.type, n.memoizedProps);
				case 5:
					C1(n, n.return), n.tag !== 5 && n.tag !== 27 || E1(n), oy(n, r);
					break;
				case 6:
					E1(n);
					break;
				case 26:
					C1(n, n.return), i = n.stateNode, n.memoizedState !== null || i === null || G || i.parentNode.removeChild(i), oy(n, r);
					break;
				case 22:
					n.memoizedState === null && oy(n, r);
					break;
				case 30:
					C1(n, n.return), oy(n, r);
					break;
				case 7: C1(n, n.return);
				default: oy(n, r);
			}
			e = e.sibling;
		}
	}
	function sy(e, t, n) {
		for (n = t.subtreeFlags & 8772 ? n : n & -2, t = t.child; t !== null;) {
			var r = t.alternate, i = e, a = t, o = a.flags, s = !!(n & 1);
			switch (a.tag) {
				case 0:
				case 11:
				case 15:
					sy(i, a, n), v1(4, a);
					break;
				case 1:
					if (sy(i, a, n), r = a, typeof (i = r.stateNode).componentDidMount == "function") try {
						i.componentDidMount();
					} catch (e) {
						Z(r, r.return, e);
					}
					if (r = a, (i = r.updateQueue) !== null) {
						var c = r.stateNode;
						try {
							var l = i.shared.hiddenCallbacks;
							if (l !== null) for (i.shared.hiddenCallbacks = null, i = 0; i < l.length; i++) bf(l[i], c);
						} catch (e) {
							Z(r, r.return, e);
						}
					}
					s && o & 64 && b1(a), S1(a, a.return);
					break;
				case 27: n & 2 && c0(a);
				case 5:
					a.tag !== 5 && a.tag !== 27 || T1(a), sy(i, a, n), s && r === null && o & 4 && n0(a), S1(a, a.return);
					break;
				case 6:
					T1(a);
					break;
				case 26:
					c = a.stateNode, a.memoizedState !== null || c === null || tv || n5(fx(c.ownerDocument), a.type, c), sy(i, a, n), s && r === null && o & 4 && n0(a), S1(a, a.return);
					break;
				case 12:
					sy(i, a, n);
					break;
				case 31:
					sy(i, a, n), s && o & 4 && xv(i, a);
					break;
				case 13:
					sy(i, a, n), s && o & 4 && Sv(i, a);
					break;
				case 22:
					a.memoizedState === null && sy(i, a, n), S1(a, a.return);
					break;
				case 30:
					sy(i, a, n), S1(a, a.return);
					break;
				case 7: S1(a, a.return);
				default: sy(i, a, n);
			}
			t = t.sibling;
		}
	}
	function cy(e, t) {
		var n = null;
		e !== null && e.memoizedState !== null && e.memoizedState.cachePool !== null && (n = e.memoizedState.cachePool.pool), e = null, t.memoizedState !== null && t.memoizedState.cachePool !== null && (e = t.memoizedState.cachePool.pool), e !== n && (e != null && e.refCount++, n != null && rd(n));
	}
	function ly(e, t) {
		e = null, t.alternate !== null && (e = t.alternate.memoizedState.cache), (t = t.memoizedState.cache) !== e && (t.refCount++, e != null && rd(e));
	}
	function uy(e, t, n, r) {
		var i = (n & 335544064) === n;
		if (t.subtreeFlags & (i ? 10262 : 10256)) for (t = t.child; t !== null;) dy(e, t, n, r), t = t.sibling;
		else i && T0(t);
	}
	function dy(e, t, n, r) {
		var i = (n & 335544064) === n;
		i && t.alternate === null && t.return !== null && t.return.alternate !== null && w0(t);
		var a = t.flags;
		switch (t.tag) {
			case 0:
			case 11:
			case 15:
				uy(e, t, n, r), a & 2048 && v1(9, t);
				break;
			case 1:
				uy(e, t, n, r);
				break;
			case 3:
				uy(e, t, n, r), i && lv && (e = e.containerInfo, (e = e.nodeType === 9 ? e.body : e.nodeName === "HTML" ? e.ownerDocument.body : e).style.viewTransitionName === "root" && (e.style.viewTransitionName = ""), (e = e.ownerDocument.documentElement) !== null && e.style.viewTransitionName === "none" && (e.style.viewTransitionName = "")), a & 2048 && (a = null, t.alternate !== null && (a = t.alternate.memoizedState.cache), (t = t.memoizedState.cache) !== a && (t.refCount++, a != null && rd(a)));
				break;
			case 12:
				if (a & 2048) {
					uy(e, t, n, r), a = t.stateNode;
					try {
						var o = t.memoizedProps, s = o.id, c = o.onPostCommit;
						typeof c == "function" && c(s, t.alternate === null ? "mount" : "update", a.passiveEffectDuration, -0);
					} catch (e) {
						Z(t, t.return, e);
					}
				} else uy(e, t, n, r);
				break;
			case 31:
			case 13:
				uy(e, t, n, r);
				break;
			case 23: break;
			case 22:
				o = t.stateNode, s = t.alternate, t.memoizedState === null ? (i && s !== null && s.memoizedState !== null && w0(t), o._visibility & 2 ? uy(e, t, n, r) : (o._visibility |= 2, fy(e, t, n, r, !!(t.subtreeFlags & 10256) || !1))) : (i && s !== null && s.memoizedState === null && w0(s), o._visibility & 2 ? uy(e, t, n, r) : py(e, t)), a & 2048 && cy(s, t);
				break;
			case 24:
				uy(e, t, n, r), a & 2048 && ly(t.alternate, t);
				break;
			case 30:
				i && (a = t.alternate) !== null && (_0(a.child, !0), _0(t.child, !0)), uy(e, t, n, r);
				break;
			default: uy(e, t, n, r);
		}
	}
	function fy(e, t, n, r, i) {
		for (i &&= !!(t.subtreeFlags & 10256) || !1, t = t.child; t !== null;) {
			var a = e, o = t, s = n, c = r, l = o.flags;
			switch (o.tag) {
				case 0:
				case 11:
				case 15:
					fy(a, o, s, c, i), v1(8, o);
					break;
				case 23: break;
				case 22:
					var u = o.stateNode;
					o.memoizedState === null ? (u._visibility |= 2, fy(a, o, s, c, i)) : u._visibility & 2 ? fy(a, o, s, c, i) : py(a, o), i && l & 2048 && cy(o.alternate, o);
					break;
				case 24:
					fy(a, o, s, c, i), i && l & 2048 && ly(o.alternate, o);
					break;
				default: fy(a, o, s, c, i);
			}
			t = t.sibling;
		}
	}
	function py(e, t) {
		if (t.subtreeFlags & 10256) for (t = t.child; t !== null;) {
			var n = e, r = t, i = r.flags;
			switch (r.tag) {
				case 22:
					py(n, r), i & 2048 && cy(r.alternate, r);
					break;
				case 24:
					py(n, r), i & 2048 && ly(r.alternate, r);
					break;
				default: py(n, r);
			}
			t = t.sibling;
		}
	}
	var my = 8192;
	function hy(e, t, n) {
		if (e.subtreeFlags & my) for (e = e.child; e !== null;) gy(e, t, n), e = e.sibling;
	}
	function gy(e, t, n) {
		switch (e.tag) {
			case 26:
				hy(e, t, n), e.flags & my && (e.memoizedState === null ? (e = e.stateNode, (t & 335544128) === t && s5(n, e)) : c5(n, Ev, e.memoizedState, e.memoizedProps));
				break;
			case 5:
				hy(e, t, n), e.flags & my && (e = e.stateNode, (t & 335544128) === t && s5(n, e));
				break;
			case 3:
			case 4:
				var r = Ev;
				Ev = fx(e.stateNode.containerInfo), hy(e, t, n), Ev = r;
				break;
			case 22:
				e.memoizedState === null && ((r = e.alternate) !== null && r.memoizedState !== null ? (r = my, my = 16777216, hy(e, t, n), my = r) : hy(e, t, n));
				break;
			case 30:
				if ((e.flags & my) !== 0 && (r = e.memoizedProps.name) != null && r !== "auto") {
					var i = e.stateNode;
					i.paired = null, u0 === null && (u0 = /* @__PURE__ */ new Map()), u0.set(r, i);
				}
				hy(e, t, n);
				break;
			default: hy(e, t, n);
		}
	}
	function _y(e) {
		var t = e.alternate;
		if (t !== null && (e = t.child) !== null) {
			t.child = null;
			do
				t = e.sibling, e.sibling = null, e = t;
			while (e !== null);
		}
	}
	function vy(e) {
		var t = e.deletions;
		if (e.flags & 16) {
			if (t !== null) for (var n = 0; n < t.length; n++) {
				var r = t[n];
				av = r, xy(r, e);
			}
			_y(e);
		}
		if (e.subtreeFlags & 10256) for (e = e.child; e !== null;) yy(e), e = e.sibling;
	}
	function yy(e) {
		switch (e.tag) {
			case 0:
			case 11:
			case 15:
				vy(e), e.flags & 2048 && y1(9, e, e.return);
				break;
			case 3:
			case 12:
				vy(e);
				break;
			case 22:
				var t = e.stateNode;
				e.memoizedState !== null && t._visibility & 2 && (e.return === null || e.return.tag !== 13) ? (t._visibility &= -3, by(e)) : vy(e);
				break;
			default: vy(e);
		}
	}
	function by(e) {
		var t = e.deletions;
		if (e.flags & 16) {
			if (t !== null) for (var n = 0; n < t.length; n++) {
				var r = t[n];
				av = r, xy(r, e);
			}
			_y(e);
		}
		for (e = e.child; e !== null;) {
			switch ((t = e).tag) {
				case 0:
				case 11:
				case 15:
					y1(8, t, t.return), by(t);
					break;
				case 22:
					(n = t.stateNode)._visibility & 2 && (n._visibility &= -3, by(t));
					break;
				default: by(t);
			}
			e = e.sibling;
		}
	}
	function xy(e, t) {
		for (; av !== null;) {
			var n = av;
			switch (n.tag) {
				case 0:
				case 11:
				case 15:
					y1(8, n, t);
					break;
				case 23:
				case 22:
					if (n.memoizedState !== null && n.memoizedState.cachePool !== null) {
						var r = n.memoizedState.cachePool.pool;
						r != null && r.refCount++;
					}
					break;
				case 24: rd(n.memoizedState.cache);
			}
			if ((r = n.child) !== null) r.return = n, av = r;
			else for (n = e; av !== null;) {
				r = av;
				var i = r.sibling, a = r.return;
				if (gv(r), r === n) {
					av = null;
					break;
				}
				if (i !== null) {
					i.return = a, av = i;
					break;
				}
				av = a;
			}
		}
	}
	var Sy = {
		getCacheForType: function(e) {
			var t = Su(td), n = t.data.get(e);
			return n === void 0 && (n = e(), t.data.set(e, n)), n;
		},
		cacheSignal: function() {
			return Su(td).controller.signal;
		}
	}, Cy = typeof WeakMap == "function" ? WeakMap : Map, K = 0, q = null, J = null, Y = 0, X = 0, wy = null, Ty = !1, Ey = !1, e2 = !1, t2 = 0, n2 = 0, r2 = 0, i2 = 0, a2 = 0, o2 = 0, s2 = 0, c2 = null, l2 = null, u2 = !1, d2 = 0, f2 = 0, p2 = 1e400, m2 = null, h2 = null, g2 = 0, _2 = null, v2 = null, y2 = 0, b2 = 0, x2 = null, S2 = null, C2 = null, w2 = null, T2 = null, E2 = 0, e4 = null;
	function t4() {
		return K & 2 && Y !== 0 ? Y & -Y : P.T === null ? gn() : t6();
	}
	function n4() {
		if (o2 === 0) {
			if (!(Y & 536870912) || V) {
				var e = Et;
				!((Et <<= 1) & 3932160) && (Et = 262144), o2 = e;
			} else o2 = 536870912;
		}
		return (e = ep.current) !== null && (e.flags |= 32), o2;
	}
	function r4(e, t) {
		if (t != null) {
			var n = e.stateNode, r = n.ref;
			r === null && (r = n.ref = e8(hc(e.memoizedProps, n))), w2 === null && (w2 = []), w2.push(t.bind(null, r));
		}
	}
	function i4(e, t, n) {
		(e === q && (X === 2 || X === 9) || e.cancelPendingCommit !== null) && (d4(e, 0), c4(e, Y, o2, !1)), ln(e, n), K & 2 && e === q || (e === q && (!(K & 2) && (i2 |= n), n2 === 4 && c4(e, Y, o2, !1)), x3(e));
	}
	function a4(e, t, n) {
		if (K & 6) throw Error(a(327));
		var r = !n && !(t & 127) && (t & e.expiredLanes) === 0 || rn(e, t), i = r ? y4(e, t) : _4(e, t, !0), o = r;
		do {
			if (i === 0) {
				Ey && !r && c4(e, t, 0, !1);
				break;
			}
			if (n = e.current.alternate, o && !s4(n)) i = _4(e, t, !1), o = !1;
			else {
				if (i === 2) {
					if (o = t, e.errorRecoveryDisabledLanes & o) var s = 0;
					else s = e.pendingLanes & -536870913, s = s === 0 ? s & 536870912 ? 536870912 : 0 : s;
					if (s !== 0) {
						t = s;
						e: {
							var c = e;
							i = c2;
							var l = c.current.memoizedState.isDehydrated;
							if (l && (d4(c, s).flags |= 256), (s = _4(c, s, !1)) !== 2 && s !== 6) {
								if (e2 && !l) {
									c.errorRecoveryDisabledLanes |= o, i2 |= o, i = 4;
									break e;
								}
								o = l2, l2 = i, o !== null && (l2 === null ? l2 = o : l2.push.apply(l2, o));
							}
							i = s;
						}
						if (o = !1, i !== 2) continue;
					}
				}
				if (i === 1) {
					d4(e, 0), c4(e, t, 0, !0);
					break;
				}
				e: {
					switch (r = e, o = i) {
						case 0:
						case 1: throw Error(a(345));
						case 4: if ((t & 4194048) !== t && (t & 62914560) !== t) break;
						case 6:
							c4(r, t, o2, !Ty);
							break e;
						case 2:
							l2 = null;
							break;
						case 3:
						case 5: break;
						default: throw Error(a(329));
					}
					if ((t & 62914560) === t && (i = d2 + 300 - dt(), 10 < i)) {
						if (c4(r, t, o2, !Ty), nn(r, 0, !0) !== 0) break e;
						y2 = t, r.timeoutHandle = lb(o4.bind(null, r, n, l2, m2, u2, t, o2, i2, s2, Ty, o, "Throttled", -0, 0), i);
						break e;
					}
					o4(r, n, l2, m2, u2, t, o2, i2, s2, Ty, o, null, -0, 0);
				}
				break;
			}
		} while (1);
		x3(e);
	}
	function o4(e, t, n, r, i, a, o, s, c, l, u, d, f, p) {
		e.timeoutHandle = -1;
		var m = t.subtreeFlags, h = (a & 335544064) === a;
		d = null, (h || m & 8192 || (m & 16785408) == 16785408) && (d = {
			stylesheets: null,
			count: 0,
			imgCount: 0,
			imgBytes: 0,
			suspenseyImages: [],
			waitingForImages: !0,
			waitingForViewTransition: !1,
			unsuspend: gi
		}, u0 = null, gy(t, a, d), h && (m = d, h = e.containerInfo, (h = (h.nodeType === 9 ? h : h.ownerDocument).__reactViewTransition) != null && (m.count++, m.waitingForViewTransition = !0, m = f5.bind(m), h.finished.then(m, m))), m = (a & 62914560) === a ? d2 - dt() : (a & 4194048) === a ? f2 - dt() : 0, (m = u5(d, m)) !== null) ? (y2 = a, e.cancelPendingCommit = m(E4.bind(null, e, t, a, n, r, i, o, s, c, l, u, d, null, f, p)), c4(e, a, o, !l)) : E4(e, t, a, n, r, i, o, s, c, l, u, d);
	}
	function s4(e) {
		for (var t = e;;) {
			var n = t.tag;
			if ((n === 0 || n === 11 || n === 15) && t.flags & 16384 && (n = t.updateQueue) !== null && (n = n.stores) !== null) for (var r = 0; r < n.length; r++) {
				var i = n[r], a = i.getSnapshot;
				i = i.value;
				try {
					if (!fs(a(), i)) return !1;
				} catch {
					return !1;
				}
			}
			if (n = t.child, t.subtreeFlags & 16384 && n !== null) n.return = t, t = n;
			else {
				if (t === e) break;
				for (; t.sibling === null;) {
					if (t.return === null || t.return === e) return !0;
					t = t.return;
				}
				t.sibling.return = t.return, t = t.sibling;
			}
		}
		return !0;
	}
	function c4(e, t, n, r) {
		t = an(e, t), t &= ~a2, t &= ~i2, e.suspendedLanes |= t, e.pingedLanes &= ~t, r && (e.warmLanes |= t), r = e.expirationTimes;
		for (var i = t; 0 < i;) {
			var a = 31 - Ct(i), o = 1 << a;
			r[a] = -1, i &= ~o;
		}
		n !== 0 && dn(e, n, t);
	}
	function l4() {
		return K & 6 ? !0 : (S3(0, !1), !1);
	}
	function u4() {
		if (J !== null) {
			if (X === 0) var e = J.return;
			else e = J, mu = pu = null, tm(e), tf = null, nf = 0, e = J;
			for (; e !== null;) _1(e.alternate, e), e = e.return;
			J = null;
		}
	}
	function d4(e, t) {
		var n = e.timeoutHandle;
		return n !== -1 && (e.timeoutHandle = -1, ub(n)), (n = e.cancelPendingCommit) !== null && (e.cancelPendingCommit = null, n()), y2 = 0, u4(), q = e, J = n = al(e.current, null), Y = t, X = 0, wy = null, Ty = !1, Ey = rn(e, t), e2 = !1, s2 = o2 = a2 = i2 = r2 = n2 = 0, l2 = c2 = null, u2 = !1, t2 = an(e, t), Sc(), n;
	}
	function f4(e, t) {
		H = null, P.H = dg, t === vd || t === bd ? (t = Ed(), X = 3) : t === yd ? (t = Ed(), X = 4) : X = t === n_ ? 8 : typeof t == "object" && t && typeof t.then == "function" ? 6 : 1, wy = t, J === null && (n2 = 1, Cg(e, pl(t, e.current)));
	}
	function p4() {
		var e = ep.current;
		return e === null ? !0 : (Y & 4194048) === Y ? tp === null : (Y & 62914560) === Y || Y & 536870912 ? e === tp : !1;
	}
	function m4() {
		var e = P.H;
		return P.H = dg, e === null ? dg : e;
	}
	function h4() {
		var e = P.A;
		return P.A = Sy, e;
	}
	function g4() {
		n2 = 4, Ty || (Y & 4194048) !== Y && ep.current !== null || (Ey = !0), !(r2 & 0x7ffffff) && !(i2 & 0x7ffffff) || q === null || c4(q, Y, o2, !1);
	}
	function _4(e, t, n) {
		var r = K;
		K |= 2;
		var i = m4(), a = h4();
		(q !== e || Y !== t) && (m2 = null, d4(e, t)), t = !1;
		var o = n2;
		e: do
			try {
				if (X !== 0 && J !== null) {
					var s = J, c = wy;
					switch (X) {
						case 8:
							u4(), o = 6;
							break e;
						case 3:
						case 2:
						case 9:
						case 6:
							ep.current === null && (t = !0);
							var l = X;
							if (X = 0, wy = null, C4(e, s, c, l), n && Ey) {
								o = 0;
								break e;
							}
							break;
						default: l = X, X = 0, wy = null, C4(e, s, c, l);
					}
				}
				v4(), o = n2;
				break;
			} catch (t) {
				f4(e, t);
			}
		while (1);
		return t && e.shellSuspendCounter++, mu = pu = null, K = r, P.H = i, P.A = a, J === null && (q = null, Y = 0, Sc()), o;
	}
	function v4() {
		for (; J !== null;) x4(J);
	}
	function y4(e, t) {
		var n = K;
		K |= 2;
		var r = m4(), i = h4();
		q !== e || Y !== t ? (m2 = null, p2 = dt() + 500, d4(e, t)) : Ey = rn(e, t);
		e: do
			try {
				if (X !== 0 && J !== null) {
					t = J;
					var o = wy;
					t: switch (X) {
						case 1:
							X = 0, wy = null, C4(e, t, o, 1);
							break;
						case 2:
						case 9:
							if (Sd(o)) {
								X = 0, wy = null, S4(t);
								break;
							}
							t = function() {
								X !== 2 && X !== 9 || q !== e || (X = 7), x3(e);
							}, o.then(t, t);
							break e;
						case 3:
							X = 7;
							break e;
						case 4:
							X = 5;
							break e;
						case 7:
							Sd(o) ? (X = 0, wy = null, S4(t)) : (X = 0, wy = null, C4(e, t, o, 7));
							break;
						case 5:
							var s = null;
							switch (J.tag) {
								case 26: s = J.memoizedState;
								case 5:
								case 27:
									var c = J;
									if (s ? a5(s) : c.stateNode.complete) {
										X = 0, wy = null;
										var l = c.sibling;
										if (l !== null) J = l;
										else {
											var u = c.return;
											u === null ? J = null : (J = u, w4(u));
										}
										break t;
									}
							}
							X = 0, wy = null, C4(e, t, o, 5);
							break;
						case 6:
							X = 0, wy = null, C4(e, t, o, 6);
							break;
						case 8:
							u4(), n2 = 6;
							break e;
						default: throw Error(a(462));
					}
				}
				b4();
				break;
			} catch (t) {
				f4(e, t);
			}
		while (1);
		return mu = pu = null, P.H = r, P.A = i, K = n, J === null ? (q = null, Y = 0, Sc(), n2) : 0;
	}
	function b4() {
		for (; J !== null && !lt();) x4(J);
	}
	function x4(e) {
		var t = l1(e.alternate, e, t2);
		e.memoizedProps = e.pendingProps, t === null ? w4(e) : J = t;
	}
	function S4(e) {
		var t = e, n = t.alternate;
		switch (t.tag) {
			case 15:
			case 0:
				t = g_(n, t, t.pendingProps, t.type, void 0, Y);
				break;
			case 11:
				t = g_(n, t, t.pendingProps, t.type.render, t.ref, Y);
				break;
			case 5:
				tm(t);
				var r = t;
				r === tu && (V ? (su(r), r.tag === 5 && r.stateNode != null && (B = r.stateNode)) : (su(r), V = !0));
			default: _1(n, t), t = J = ol(t, t2), t = l1(n, t, t2);
		}
		e.memoizedProps = e.pendingProps, t === null ? w4(e) : J = t;
	}
	function C4(e, t, n, r) {
		mu = pu = null, tm(t), tf = null, nf = 0;
		var i = t.return;
		try {
			if (t_(e, i, t, n, Y)) {
				n2 = 1, Cg(e, pl(n, e.current)), J = null;
				return;
			}
		} catch (t) {
			if (i !== null) throw J = i, t;
			n2 = 1, Cg(e, pl(n, e.current)), J = null;
			return;
		}
		t.flags & 32768 ? (V || r === 1 ? e = !0 : Ey || Y & 536870912 ? e = !1 : (Ty = e = !0, (r === 2 || r === 9 || r === 3 || r === 6) && (r = ep.current) !== null && r.tag === 13 && (r.flags |= 16384)), T4(t, e)) : w4(t);
	}
	function w4(e) {
		var t = e;
		do {
			if (t.flags & 32768) {
				T4(t, Ty);
				return;
			}
			e = t.return;
			var n = h1(t.alternate, t, t2);
			if (n !== null) {
				J = n;
				return;
			}
			if ((t = t.sibling) !== null) {
				J = t;
				return;
			}
			J = t = e;
		} while (t !== null);
		n2 === 0 && (n2 = 5);
	}
	function T4(e, t) {
		do {
			var n = g1(e.alternate, e);
			if (n !== null) {
				n.flags &= 32767, J = n;
				return;
			}
			if ((n = e.return) !== null && (n.flags |= 32768, n.subtreeFlags = 0, n.deletions = null), !t && (e = e.sibling) !== null) {
				J = e;
				return;
			}
			J = e = n;
		} while (e !== null);
		n2 = 6, J = null;
	}
	function E4(e, t, n, r, i, o, s, c, l, u, d, f) {
		e.cancelPendingCommit = null;
		do
			s3();
		while (g2 !== 0);
		if (K & 6) throw Error(a(327));
		if (t !== null) {
			if (t === e.current) throw Error(a(177));
			e === q && (J = q = null, Y = 0), v2 = t, _2 = e, y2 = n, x2 = i, S2 = r, e3(e, t, n, s, c, l, f);
		}
	}
	function e3(e, t, n, r, i, a, o) {
		var s = t.lanes | t.childLanes;
		if (b2 = s, s |= xc, un(e, n, s, r, i, a), w2 = null, (n & 335544064) === n ? (T2 = function(e) {
			var t = e.transitionTypes;
			return e.transitionTypes = null, t;
		}(e), r = 10262) : (T2 = null, r = 10256), (t.subtreeFlags & r) !== 0 || (t.flags & r) !== 0 ? (e.callbackNode = null, e.callbackPriority = 0, function(e, t) {
			return st(e, t);
		}(ht, function() {
			return c3(), null;
		})) : (e.callbackNode = null, e.callbackPriority = 0), l0 = !1, r = !!(t.flags & 13878), t.subtreeFlags & 13878 || r) {
			r = P.T, P.T = null, i = F.p, F.p = 2, a = K, K |= 4;
			try {
				uv(e, t, n);
			} finally {
				K = a, F.p = i, P.T = r;
			}
		}
		g2 = 1, l0 ? C2 = Tb(o, e.containerInfo, T2, r3, i3, n3, a3, c3, t3, null, null) : (r3(), i3(), a3());
	}
	function t3(e) {
		g2 !== 0 && (0, _2.onRecoverableError)(e, { componentStack: null });
	}
	function n3() {
		g2 === 3 && (g2 = 0, iy(v2, _2), g2 = 4);
	}
	function r3() {
		if (g2 === 1) {
			g2 = 0;
			var e = _2, t = v2, n = y2, r = !!(t.flags & 13878);
			if (t.subtreeFlags & 13878 || r) {
				r = P.T, P.T = null;
				var i = F.p;
				F.p = 2;
				var a = K;
				K |= 4;
				try {
					sv = cv = !1, ey(t, e, n), n = nb;
					var o = vs(e.containerInfo), s = n.focusedElem, c = n.selectionRange;
					if (o !== s && s && s.ownerDocument && _s(s.ownerDocument.documentElement, s)) {
						if (c !== null && ys(s)) {
							var l = c.start, u = c.end;
							if (u === void 0 && (u = l), "selectionStart" in s) s.selectionStart = l, s.selectionEnd = Math.min(u, s.value.length);
							else {
								var d = s.ownerDocument || document, f = d && d.defaultView || window;
								if (f.getSelection) {
									var p = f.getSelection(), m = s.textContent.length, h = Math.min(c.start, m), g = c.end === void 0 ? h : Math.min(c.end, m);
									!p.extend && h > g && (o = g, g = h, h = o);
									var _ = gs(s, h), v = gs(s, g);
									if (_ && v && (p.rangeCount !== 1 || p.anchorNode !== _.node || p.anchorOffset !== _.offset || p.focusNode !== v.node || p.focusOffset !== v.offset)) {
										var y = d.createRange();
										y.setStart(_.node, _.offset), p.removeAllRanges(), h > g ? (p.addRange(y), p.extend(v.node, v.offset)) : (y.setEnd(v.node, v.offset), p.addRange(y));
									}
								}
							}
						}
						for (d = [], p = s; p = p.parentNode;) p.nodeType === 1 && d.push({
							element: p,
							left: p.scrollLeft,
							top: p.scrollTop
						});
						for (typeof s.focus == "function" && s.focus(), s = 0; s < d.length; s++) {
							var b = d[s];
							b.element.scrollLeft = b.left, b.element.scrollTop = b.top;
						}
					}
					T5 = !!tb, nb = tb = null;
				} finally {
					K = a, F.p = i, P.T = r;
				}
			}
			e.current = t, g2 = 2;
		}
	}
	function i3() {
		if (g2 === 2) {
			g2 = 0;
			var e = _2, t = v2, n = !!(t.flags & 8772);
			if (t.subtreeFlags & 8772 || n) {
				n = P.T, P.T = null;
				var r = F.p;
				F.p = 2;
				var i = K;
				K |= 4;
				try {
					fv(e, t.alternate, t);
				} finally {
					K = i, F.p = r, P.T = n;
				}
			}
			g2 = 3;
		}
	}
	function a3() {
		if (g2 === 4 || g2 === 3) {
			g2 = 0;
			var e = C2;
			C2 = null, ut();
			var t = _2, n = v2, r = y2, i = S2, a = (r & 335544064) === r ? 10262 : 10256;
			if ((n.subtreeFlags & a) !== 0 || (n.flags & a) !== 0 ? g2 = 5 : (g2 = 0, v2 = _2 = null, o3(t, t.pendingLanes)), (a = t.pendingLanes) === 0 && (h2 = null), hn(r), n = n.stateNode, xt && typeof xt.onCommitFiberRoot == "function") try {
				xt.onCommitFiberRoot(bt, n, void 0, (n.current.flags & 128) == 128);
			} catch {}
			if (i !== null) {
				n = P.T, a = F.p, F.p = 2, P.T = null;
				try {
					for (var o = t.onRecoverableError, s = 0; s < i.length; s++) {
						var c = i[s];
						o(c.value, { componentStack: c.stack });
					}
				} finally {
					P.T = n, F.p = a;
				}
			}
			if (i = w2, o = T2, T2 = null, i !== null && (w2 = null, o === null && (o = []), e !== null)) for (c = 0; c < i.length; c++) (n = (0, i[c])(o)) !== void 0 && e.finished.finally(n);
			y2 & 3 && s3(), x3(t), a = t.pendingLanes, r & 261930 && a & 42 ? t === e4 ? E2++ : (E2 = 0, e4 = t) : (E2 = 0, e4 = null), S3(0, !1);
		}
	}
	function o3(e, t) {
		(e.pooledCacheLanes &= t) === 0 && (t = e.pooledCache) != null && (e.pooledCache = null, rd(t));
	}
	function s3() {
		return C2 !== null && (C2.skipTransition(), C2 = null), r3(), i3(), a3(), c3();
	}
	function c3() {
		if (g2 !== 5) return !1;
		var e = _2, t = b2;
		b2 = 0;
		var n = hn(y2), r = P.T, i = F.p;
		try {
			F.p = 32 > n ? 32 : n, P.T = null, n = x2, x2 = null;
			var o = _2, s = y2;
			if (g2 = 0, v2 = _2 = null, y2 = 0, K & 6) throw Error(a(331));
			var c = K;
			if (K |= 4, yy(o.current), dy(o, o.current, s, n), K = c, S3(0, !1), xt && typeof xt.onPostCommitFiberRoot == "function") try {
				xt.onPostCommitFiberRoot(bt, o);
			} catch {}
			return !0;
		} finally {
			F.p = i, P.T = r, o3(e, t);
		}
	}
	function l3(e, t, n) {
		t = pl(n, t), t = Tg(e.stateNode, t, 2), (e = mf(e, t, 2)) !== null && (ln(e, 2), x3(e));
	}
	function Z(e, t, n) {
		if (e.tag === 3) l3(e, e, n);
		else for (; t !== null;) {
			if (t.tag === 3) {
				l3(t, e, n);
				break;
			}
			if (t.tag === 1) {
				var r = t.stateNode;
				if (typeof t.type.getDerivedStateFromError == "function" || typeof r.componentDidCatch == "function" && (h2 === null || !h2.has(r))) {
					e = pl(n, e), n = Eg(2), (r = mf(t, n, 2)) !== null && (e_(n, r, t, e), ln(r, 2), x3(r));
					break;
				}
			}
			t = t.return;
		}
	}
	function u3(e, t, n) {
		var r = e.pingCache;
		if (r === null) {
			r = e.pingCache = new Cy();
			var i = /* @__PURE__ */ new Set();
			r.set(t, i);
		} else (i = r.get(t)) === void 0 && (i = /* @__PURE__ */ new Set(), r.set(t, i));
		i.has(n) || (e2 = !0, i.add(n), e = d3.bind(null, e, t, n), t.then(e, e));
	}
	function d3(e, t, n) {
		var r = e.pingCache;
		r !== null && r.delete(t), e.pingedLanes |= e.suspendedLanes & n, e.warmLanes &= ~n, q === e && (Y & n) === n && (n2 === 4 || n2 === 3 && (Y & 62914560) === Y && 300 > dt() - d2 ? K & 2 ? a2 |= n : d4(e, 0) : a2 |= n, s2 === Y && (s2 = 0)), x3(e);
	}
	function f3(e, t) {
		t === 0 && (t = sn()), (e = Tc(e, t)) !== null && (ln(e, t), x3(e));
	}
	function p3(e) {
		var t = e.memoizedState, n = 0;
		t !== null && (n = t.retryLane), f3(e, n);
	}
	function m3(e, t) {
		var n = 0;
		switch (e.tag) {
			case 31:
			case 13:
				var r = e.stateNode, i = e.memoizedState;
				i !== null && (n = i.retryLane);
				break;
			case 19:
				r = e.stateNode;
				break;
			case 22:
				r = e.stateNode._retryCache;
				break;
			default: throw Error(a(314));
		}
		r !== null && r.delete(t), f3(e, n);
	}
	var h3 = null, g3 = null, _3 = !1, v3 = !1, y3 = !1, b3 = 0;
	function x3(e) {
		e !== g3 && e.next === null && (g3 === null ? h3 = g3 = e : g3 = g3.next = e), v3 = !0, _3 || (_3 = !0, pb(function() {
			K & 6 ? st(pt, C3) : w3();
		}));
	}
	function S3(e, t) {
		if (!y3 && v3) {
			y3 = !0;
			do
				for (var n = !1, r = h3; r !== null;) {
					if (!t) {
						if (e !== 0) {
							var i = r.pendingLanes;
							if (i === 0) var a = 0;
							else {
								var o = r.suspendedLanes, s = r.pingedLanes;
								a = (1 << 31 - Ct(42 | e) + 1) - 1, a &= i & ~(o & ~s), a = a & 0xc000095 ? a & 0xc000095 | 1 : a ? a | 2 : 0;
							}
							a !== 0 && (n = !0, e6(r, a));
						} else a = Y, !((a = nn(r, r === q ? a : 0, r.cancelPendingCommit !== null || r.timeoutHandle !== -1)) & 3) || rn(r, a) || (n = !0, e6(r, a));
					}
					r = r.next;
				}
			while (n);
			y3 = !1;
		}
	}
	function C3() {
		w3();
	}
	function w3() {
		v3 = _3 = !1;
		var e = 0;
		b3 !== 0 && function() {
			var e = window.event;
			return e && e.type === "popstate" ? e !== cb && (cb = e, !0) : (cb = null, !1);
		}() && (e = b3);
		for (var t = dt(), n = null, r = h3; r !== null;) {
			var i = r.next, a = T3(r, t);
			a === 0 ? (r.next = null, n === null ? h3 = i : n.next = i, i === null && (g3 = n)) : (n = r, (e !== 0 || a & 3) && (v3 = !0)), r = i;
		}
		g2 !== 0 && g2 !== 5 || S3(e, !1), b3 !== 0 && (b3 = 0);
	}
	function T3(e, t) {
		for (var n = e.suspendedLanes, r = e.pingedLanes, i = e.expirationTimes, a = e.pendingLanes & -62914561; 0 < a;) {
			var o = 31 - Ct(a), s = 1 << o, c = i[o];
			c === -1 ? ((s & n) === 0 || (s & r) !== 0) && (i[o] = on(s, t)) : c <= t && (e.expiredLanes |= s), a &= ~s;
		}
		if (t = q, n = Y, n = nn(e, e === t ? n : 0, e.cancelPendingCommit !== null || e.timeoutHandle !== -1), r = e.callbackNode, n === 0 || e === t && (X === 2 || X === 9) || e.cancelPendingCommit !== null) return r !== null && r !== null && ct(r), e.callbackNode = null, e.callbackPriority = 0;
		if (!(n & 3) || rn(e, n)) {
			if ((t = n & -n) === e.callbackPriority) return t;
			switch (r !== null && ct(r), hn(n)) {
				case 2:
				case 8:
					n = mt;
					break;
				case 32:
					n = ht;
					break;
				case 268435456:
					n = _t;
					break;
				default: n = ht;
			}
			return r = E3.bind(null, e), n = st(n, r), e.callbackPriority = t, e.callbackNode = n, t;
		}
		return r !== null && r !== null && ct(r), e.callbackPriority = 2, e.callbackNode = null, 2;
	}
	function E3(e, t) {
		if (g2 !== 0 && g2 !== 5) return e.callbackNode = null, e.callbackPriority = 0, null;
		var n = e.callbackNode;
		if (s3() && e.callbackNode !== n) return null;
		var r = Y;
		return (r = nn(e, e === q ? r : 0, e.cancelPendingCommit !== null || e.timeoutHandle !== -1)) === 0 ? null : (a4(e, r, t), T3(e, dt()), e.callbackNode != null && e.callbackNode === n ? E3.bind(null, e) : null);
	}
	function e6(e, t) {
		if (s3()) return null;
		a4(e, t, !0);
	}
	function t6() {
		if (b3 === 0) {
			var e = cd;
			e === 0 && (e = Tt, !((Tt <<= 1) & 261888) && (Tt = 256)), b3 = e;
		}
		return b3;
	}
	function n6(e) {
		return e == null || typeof e == "symbol" || typeof e == "boolean" ? null : typeof e == "function" ? e : hi(e);
	}
	function r6(e, t, n, r, i) {
		if (t === "submit" && n && n.stateNode === i) {
			var a = n6((i[Sn] || null).action), o = r.submitter;
			o && (t = (t = o[Sn] || null) ? n6(t.formAction) : o.getAttribute("formAction")) !== null && (a = t, o = null);
			var s = new ua("action", "action", null, r, i);
			e.push({
				event: s,
				listeners: [{
					instance: null,
					listener: function() {
						if (r.defaultPrevented) {
							if (b3 !== 0) {
								var e = new FormData(i, o);
								wh(n, {
									pending: !0,
									data: e,
									method: i.method,
									action: a
								}, null, e);
							}
						} else typeof a == "function" && (s.preventDefault(), e = new FormData(i, o), wh(n, {
							pending: !0,
							data: e,
							method: i.method,
							action: a
						}, a, e));
					},
					currentTarget: i
				}]
			});
		}
	}
	for (var i6 = 0; i6 < fc.length; i6++) {
		var a6 = fc[i6];
		pc(a6.toLowerCase(), "on" + (a6[0].toUpperCase() + a6.slice(1)));
	}
	pc(ic, "onAnimationEnd"), pc(ac, "onAnimationIteration"), pc(oc, "onAnimationStart"), pc("dblclick", "onDoubleClick"), pc("focusin", "onFocus"), pc("focusout", "onBlur"), pc(sc, "onTransitionRun"), pc(cc, "onTransitionStart"), pc(lc, "onTransitionCancel"), pc(uc, "onTransitionEnd"), pr("onMouseEnter", ["mouseout", "mouseover"]), pr("onMouseLeave", ["mouseout", "mouseover"]), pr("onPointerEnter", ["pointerout", "pointerover"]), pr("onPointerLeave", ["pointerout", "pointerover"]), fr("onChange", "change click focusin focusout input keydown keyup selectionchange".split(" ")), fr("onSelect", "focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" ")), fr("onBeforeInput", [
		"compositionend",
		"keypress",
		"textInput",
		"paste"
	]), fr("onCompositionEnd", "compositionend focusout keydown keypress keyup mousedown".split(" ")), fr("onCompositionStart", "compositionstart focusout keydown keypress keyup mousedown".split(" ")), fr("onCompositionUpdate", "compositionupdate focusout keydown keypress keyup mousedown".split(" "));
	var o6 = "abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "), s6 = new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(o6));
	function c6(e, t) {
		t = !!(t & 4);
		for (var n = 0; n < e.length; n++) {
			var r = e[n], i = r.event;
			r = r.listeners;
			e: {
				var a = void 0;
				if (t) for (var o = r.length - 1; 0 <= o; o--) {
					var s = r[o], c = s.instance, l = s.currentTarget;
					if (s = s.listener, c !== a && i.isPropagationStopped()) break e;
					a = s, i.currentTarget = l;
					try {
						a(i);
					} catch (e) {
						vc(e);
					}
					i.currentTarget = null, a = c;
				}
				else for (o = 0; o < r.length; o++) {
					if (s = r[o], c = s.instance, l = s.currentTarget, s = s.listener, c !== a && i.isPropagationStopped()) break e;
					a = s, i.currentTarget = l;
					try {
						a(i);
					} catch (e) {
						vc(e);
					}
					i.currentTarget = null, a = c;
				}
			}
		}
	}
	function Q(e, t) {
		var n = t[wn];
		n === void 0 && (n = t[wn] = /* @__PURE__ */ new Set());
		var r = e + "__bubble";
		n.has(r) || (f6(t, e, 2, !1), n.add(r));
	}
	function l6(e, t, n) {
		var r = 0;
		t && (r |= 4), f6(n, e, r, t);
	}
	var u6 = "_reactListening" + Math.random().toString(36).slice(2);
	function d6(e) {
		if (!e[u6]) {
			e[u6] = !0, ur.forEach(function(t) {
				t !== "selectionchange" && (s6.has(t) || l6(t, !1, e), l6(t, !0, e));
			});
			var t = e.nodeType === 9 ? e : e.ownerDocument;
			t === null || t[u6] || (t[u6] = !0, l6("selectionchange", !1, t));
		}
	}
	function f6(e, t, n, r) {
		switch (a7(t)) {
			case 2:
				var i = E5;
				break;
			case 8:
				i = e7;
				break;
			default: i = t7;
		}
		n = i.bind(null, t, n, e), i = void 0, !Ei || t !== "touchstart" && t !== "touchmove" && t !== "wheel" || (i = !0), r ? i === void 0 ? e.addEventListener(t, n, !0) : e.addEventListener(t, n, {
			capture: !0,
			passive: i
		}) : i === void 0 ? e.addEventListener(t, n, !1) : e.addEventListener(t, n, { passive: i });
	}
	function p6(e, t, n, r, i) {
		var a = r;
		if (!(t & 1) && !(t & 2) && r !== null) e: for (;;) {
			if (r === null) return;
			var s = r.tag;
			if (s === 3 || s === 4) {
				var c = r.stateNode.containerInfo;
				if (c === i) break;
				if (s === 4) for (s = r.return; s !== null;) {
					var l = s.tag;
					if ((l === 3 || l === 4) && s.stateNode.containerInfo === i) return;
					s = s.return;
				}
				for (; c !== null;) {
					if ((s = ir(c)) === null) return;
					if ((l = s.tag) === 5 || l === 6 || l === 26 || l === 27) {
						r = a = s;
						continue e;
					}
					c = c.parentNode;
				}
			}
			r = r.return;
		}
		Ci(function() {
			var r = a, i = vi(n), s = [];
			e: {
				var c = dc.get(e);
				if (c !== void 0) {
					var l = ua, u = e;
					switch (e) {
						case "keypress": if (aa(n) === 0) break e;
						case "keydown":
						case "keyup":
							l = to;
							break;
						case "focusin":
							u = "focus", l = ya;
							break;
						case "focusout":
							u = "blur", l = ya;
							break;
						case "beforeblur":
						case "afterblur":
							l = ya;
							break;
						case "click": if (n.button === 2) break e;
						case "auxclick":
						case "dblclick":
						case "mousedown":
						case "mousemove":
						case "mouseup":
						case "mouseout":
						case "mouseover":
						case "contextmenu":
							l = _a;
							break;
						case "drag":
						case "dragend":
						case "dragenter":
						case "dragexit":
						case "dragleave":
						case "dragover":
						case "dragstart":
						case "drop":
							l = va;
							break;
						case "touchcancel":
						case "touchend":
						case "touchmove":
						case "touchstart":
							l = io;
							break;
						case ic:
						case ac:
						case oc:
							l = ba;
							break;
						case uc:
							l = ao;
							break;
						case "scroll":
						case "scrollend":
							l = fa;
							break;
						case "wheel":
							l = oo;
							break;
						case "copy":
						case "cut":
						case "paste":
							l = xa;
							break;
						case "gotpointercapture":
						case "lostpointercapture":
						case "pointercancel":
						case "pointerdown":
						case "pointermove":
						case "pointerout":
						case "pointerover":
						case "pointerup":
							l = no;
							break;
						case "submit":
							l = ro;
							break;
						case "toggle":
						case "beforetoggle": l = so;
					}
					var d = !!(t & 4), f = !d && (e === "scroll" || e === "scrollend"), p = d ? c === null ? null : c + "Capture" : c;
					d = [];
					for (var m = r, h; m !== null;) {
						var g = m;
						if (h = g.stateNode, (g = g.tag) !== 5 && g !== 26 && g !== 27 || h === null || p === null || (g = wi(m, p)) != null && d.push(m6(m, g, h)), f) break;
						m = m.return;
					}
					0 < d.length && (c = new l(c, u, null, n, i), s.push({
						event: c,
						listeners: d
					}));
				}
			}
			if (!(t & 7)) {
				e: {
					if (l = e === "mouseover" || e === "pointerover", c = e === "mouseout" || e === "pointerout", l && n !== _i && (u = n.relatedTarget || n.fromElement) && (ir(u) || u[Cn])) break e;
					(c || l) && (u = i.window === i ? i : (l = i.ownerDocument) ? l.defaultView || l.parentWindow : window, c ? (l = n.relatedTarget || n.toElement, c = r, (l = l ? ir(l) : null) !== null && (f = o(l), d = l.tag, l !== f || d !== 5 && d !== 27 && d !== 6) && (l = null)) : (c = null, l = r), c !== l && (d = _a, g = "onMouseLeave", p = "onMouseEnter", m = "mouse", (e === "pointerout" || e === "pointerover") && (d = no, g = "onPointerLeave", p = "onPointerEnter", m = "pointer"), f = c == null ? u : or(c), h = l == null ? u : or(l), u = new d(g, m + "leave", c, n, i), u.target = f, u.relatedTarget = h, g = null, ir(i) === r && (d = new d(p, m + "enter", l, n, i), d.target = h, d.relatedTarget = f, g = d), f = g, d = c && l ? C(c, l, g6) : null, c !== null && _6(s, u, c, d, !1), l !== null && f !== null && _6(s, f, l, d, !0)));
				}
				e: {
					if (c = r ? or(r) : window, (l = c.nodeName && c.nodeName.toLowerCase()) === "select" || l === "input" && c.type === "file") var _ = ts;
					else if (So(c)) {
						if (ns) _ = ds;
						else {
							_ = ls;
							var v = cs;
						}
					} else !(l = c.nodeName) || l.toLowerCase() !== "input" || c.type !== "checkbox" && c.type !== "radio" ? r && fi(r.elementType) && (_ = ts) : _ = us;
					if (_ &&= _(e, r)) {
						Co(s, _, n, i);
						break e;
					}
					v && v(e, c, r);
				}
				switch (v = r ? or(r) : window, e) {
					case "focusin":
						(So(v) || v.contentEditable === "true") && (xs = v, Ss = r, Cs = null);
						break;
					case "focusout":
						Cs = Ss = xs = null;
						break;
					case "mousedown":
						ws = !0;
						break;
					case "contextmenu":
					case "mouseup":
					case "dragend":
						ws = !1, Ts(s, n, i);
						break;
					case "selectionchange": if (bs) break;
					case "keydown":
					case "keyup": Ts(s, n, i);
				}
				var y;
				if (lo) e: {
					switch (e) {
						case "compositionstart":
							var b = "onCompositionStart";
							break e;
						case "compositionend":
							b = "onCompositionEnd";
							break e;
						case "compositionupdate":
							b = "onCompositionUpdate";
							break e;
					}
					b = void 0;
				}
				else vo ? go(e, n) && (b = "onCompositionEnd") : e === "keydown" && n.keyCode === 229 && (b = "onCompositionStart");
				b && (po && n.locale !== "ko" && (vo || b !== "onCompositionStart" ? b === "onCompositionEnd" && vo && (y = ia()) : (ta = i, na = "value" in ta ? ta.value : ta.textContent, vo = !0)), v = h6(r, b), 0 < v.length && (b = new Sa(b, e, null, n, i), s.push({
					event: b,
					listeners: v
				}), (y || (y = _o(n)) !== null) && (b.data = y))), (y = fo ? yo(e, n) : bo(e, n)) && (b = h6(r, "onBeforeInput"), 0 < b.length && (v = new Sa("onBeforeInput", "beforeinput", null, n, i), s.push({
					event: v,
					listeners: b
				}), v.data = y)), r6(s, e, r, n, i);
			}
			c6(s, t);
		});
	}
	function m6(e, t, n) {
		return {
			instance: e,
			listener: t,
			currentTarget: n
		};
	}
	function h6(e, t) {
		for (var n = t + "Capture", r = []; e !== null;) {
			var i = e, a = i.stateNode;
			if ((i = i.tag) !== 5 && i !== 26 && i !== 27 || a === null || ((i = wi(e, n)) != null && r.unshift(m6(e, i, a)), (i = wi(e, t)) != null && r.push(m6(e, i, a))), e.tag === 3) return r;
			e = e.return;
		}
		return [];
	}
	function g6(e) {
		if (e === null) return null;
		do
			e = e.return;
		while (e && e.tag !== 5 && e.tag !== 27);
		return e || null;
	}
	function _6(e, t, n, r, i) {
		for (var a = t._reactName, o = []; n !== null && n !== r;) {
			var s = n, c = s.alternate, l = s.stateNode;
			if (s = s.tag, c !== null && c === r) break;
			s !== 5 && s !== 26 && s !== 27 || l === null || (c = l, i ? (l = wi(n, a)) != null && o.unshift(m6(n, l, c)) : i || (l = wi(n, a)) != null && o.push(m6(n, l, c))), n = n.return;
		}
		o.length !== 0 && e.push({
			event: t,
			listeners: o
		});
	}
	var v6 = /\r\n?/g, y6 = /\u0000|\uFFFD/g;
	function b6(e) {
		return (typeof e == "string" ? e : "" + e).replace(v6, "\n").replace(y6, "");
	}
	function x6(e, t) {
		return t = b6(t), b6(e) === t;
	}
	function $(e, t, n, r, i, o) {
		switch (n) {
			case "children":
				if (typeof r == "string") t === "body" || t === "textarea" && r === "" || ci(e, r);
				else if (typeof r == "number" || typeof r == "bigint") t !== "body" && ci(e, "" + r);
				else return;
				break;
			case "className":
				br(e, "class", r);
				break;
			case "tabIndex":
				br(e, "tabindex", r);
				break;
			case "dir":
			case "role":
			case "viewBox":
			case "width":
			case "height":
				br(e, n, r);
				break;
			case "style":
				di(e, r, o);
				return;
			case "data": if (t !== "object") {
				br(e, "data", r);
				break;
			}
			case "src":
			case "href":
				if (r === "" && (t !== "a" || n !== "href") || r == null || typeof r == "function" || typeof r == "symbol" || typeof r == "boolean") {
					e.removeAttribute(n);
					break;
				}
				r = hi(r), e.setAttribute(n, r);
				break;
			case "action":
			case "formAction":
				if (typeof r == "function") {
					e.setAttribute(n, "javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");
					break;
				}
				if (typeof o == "function" && (n === "formAction" ? (t !== "input" && $(e, t, "name", i.name, i, null), $(e, t, "formEncType", i.formEncType, i, null), $(e, t, "formMethod", i.formMethod, i, null), $(e, t, "formTarget", i.formTarget, i, null)) : ($(e, t, "encType", i.encType, i, null), $(e, t, "method", i.method, i, null), $(e, t, "target", i.target, i, null))), r == null || typeof r == "symbol" || typeof r == "boolean") {
					e.removeAttribute(n);
					break;
				}
				r = hi(r), e.setAttribute(n, r);
				break;
			case "onClick":
				r != null && (e.onclick = gi);
				return;
			case "onScroll":
				r != null && Q("scroll", e);
				return;
			case "onScrollEnd":
				r != null && Q("scrollend", e);
				return;
			case "dangerouslySetInnerHTML":
				if (r != null) {
					if (typeof r != "object" || !("__html" in r)) throw Error(a(61));
					if ((n = r.__html) != null) {
						if (i.children != null) throw Error(a(60));
						o?.__html !== n && (e.innerHTML = n);
					}
				}
				break;
			case "multiple":
				e.multiple = r && typeof r != "function" && typeof r != "symbol";
				break;
			case "muted":
				e.muted = r && typeof r != "function" && typeof r != "symbol";
				break;
			case "suppressContentEditableWarning":
			case "suppressHydrationWarning":
			case "defaultValue":
			case "defaultChecked":
			case "innerHTML":
			case "ref":
			case "autoFocus": break;
			case "xlinkHref":
				if (r == null || typeof r == "function" || typeof r == "boolean" || typeof r == "symbol") {
					e.removeAttribute("xlink:href");
					break;
				}
				n = hi(r), e.setAttributeNS("http://www.w3.org/1999/xlink", "xlink:href", n);
				break;
			case "contentEditable":
			case "spellCheck":
			case "draggable":
			case "value":
			case "autoReverse":
			case "externalResourcesRequired":
			case "focusable":
			case "preserveAlpha":
				r != null && typeof r != "function" && typeof r != "symbol" ? e.setAttribute(n, r) : e.removeAttribute(n);
				break;
			case "inert":
			case "allowFullScreen":
			case "async":
			case "autoPlay":
			case "controls":
			case "credentialless":
			case "default":
			case "defer":
			case "disabled":
			case "disablePictureInPicture":
			case "disableRemotePlayback":
			case "formNoValidate":
			case "hidden":
			case "loop":
			case "noModule":
			case "noValidate":
			case "open":
			case "playsInline":
			case "readOnly":
			case "required":
			case "reversed":
			case "scoped":
			case "seamless":
			case "itemScope":
				r && typeof r != "function" && typeof r != "symbol" ? e.setAttribute(n, "") : e.removeAttribute(n);
				break;
			case "capture":
			case "download":
				!0 === r ? e.setAttribute(n, "") : !1 !== r && r != null && typeof r != "function" && typeof r != "symbol" ? e.setAttribute(n, r) : e.removeAttribute(n);
				break;
			case "cols":
			case "rows":
			case "size":
			case "span":
				r != null && typeof r != "function" && typeof r != "symbol" && !isNaN(r) && 1 <= r ? e.setAttribute(n, r) : e.removeAttribute(n);
				break;
			case "rowSpan":
			case "start":
				r == null || typeof r == "function" || typeof r == "symbol" || isNaN(r) ? e.removeAttribute(n) : e.setAttribute(n, r);
				break;
			case "popover":
				Q("beforetoggle", e), Q("toggle", e), yr(e, "popover", r);
				break;
			case "xlinkActuate":
				xr(e, "http://www.w3.org/1999/xlink", "xlink:actuate", r);
				break;
			case "xlinkArcrole":
				xr(e, "http://www.w3.org/1999/xlink", "xlink:arcrole", r);
				break;
			case "xlinkRole":
				xr(e, "http://www.w3.org/1999/xlink", "xlink:role", r);
				break;
			case "xlinkShow":
				xr(e, "http://www.w3.org/1999/xlink", "xlink:show", r);
				break;
			case "xlinkTitle":
				xr(e, "http://www.w3.org/1999/xlink", "xlink:title", r);
				break;
			case "xlinkType":
				xr(e, "http://www.w3.org/1999/xlink", "xlink:type", r);
				break;
			case "xmlBase":
				xr(e, "http://www.w3.org/XML/1998/namespace", "xml:base", r);
				break;
			case "xmlLang":
				xr(e, "http://www.w3.org/XML/1998/namespace", "xml:lang", r);
				break;
			case "xmlSpace":
				xr(e, "http://www.w3.org/XML/1998/namespace", "xml:space", r);
				break;
			case "is":
				yr(e, "is", r);
				break;
			case "innerText":
			case "textContent": return;
			default: if (!(2 < n.length) || n[0] !== "o" && n[0] !== "O" || n[1] !== "n" && n[1] !== "N") n = pi.get(n) || n, yr(e, n, r);
			else return;
		}
		z = !0;
	}
	function S6(e, t, n, r, i, o) {
		switch (n) {
			case "style":
				di(e, r, o);
				return;
			case "dangerouslySetInnerHTML":
				if (r != null) {
					if (typeof r != "object" || !("__html" in r)) throw Error(a(61));
					if ((n = r.__html) != null) {
						if (i.children != null) throw Error(a(60));
						o?.__html !== n && (e.innerHTML = n);
					}
				}
				break;
			case "children":
				if (typeof r == "string") ci(e, r);
				else if (typeof r == "number" || typeof r == "bigint") ci(e, "" + r);
				else return;
				break;
			case "onScroll":
				r != null && Q("scroll", e);
				return;
			case "onScrollEnd":
				r != null && Q("scrollend", e);
				return;
			case "onClick":
				r != null && (e.onclick = gi);
				return;
			case "suppressContentEditableWarning":
			case "suppressHydrationWarning":
			case "innerHTML":
			case "ref":
			case "innerText":
			case "textContent": return;
			default:
				if (!dr.hasOwnProperty(n)) e: {
					if (n[0] === "o" && n[1] === "n" && (i = n.endsWith("Capture"), o = n.slice(2, i ? n.length - 7 : void 0), t = e[Sn] || null, typeof (t = t == null ? null : t[n]) == "function" && e.removeEventListener(o, t, i), typeof r == "function")) {
						typeof t != "function" && t !== null && (n in e ? e[n] = null : e.hasAttribute(n) && e.removeAttribute(n)), e.addEventListener(o, r, i);
						break e;
					}
					z = !0, n in e ? e[n] = r : !0 === r ? e.setAttribute(n, "") : yr(e, n, r);
				}
				return;
		}
		z = !0;
	}
	function C6(e, t, n) {
		switch (t) {
			case "div":
			case "span":
			case "svg":
			case "path":
			case "a":
			case "g":
			case "p":
			case "li": break;
			case "img":
				Q("error", e), Q("load", e);
				var r = !1, i = !1, o;
				for (o in n) if (n.hasOwnProperty(o)) {
					var s = n[o];
					if (s != null) switch (o) {
						case "src":
							r = !0;
							break;
						case "srcSet":
							i = !0;
							break;
						case "children":
						case "dangerouslySetInnerHTML": throw Error(a(137, t));
						default: $(e, t, o, s, n, null);
					}
				}
				i && $(e, t, "srcSet", n.srcSet, n, null), r && $(e, t, "src", n.src, n, null);
				return;
			case "input":
				Q("invalid", e);
				var c = o = s = i = null, l = null, u = null;
				for (r in n) if (n.hasOwnProperty(r)) {
					var d = n[r];
					if (d != null) switch (r) {
						case "name":
							i = d;
							break;
						case "type":
							s = d;
							break;
						case "checked":
							l = d;
							break;
						case "defaultChecked":
							u = d;
							break;
						case "value":
							o = d;
							break;
						case "defaultValue":
							c = d;
							break;
						case "children":
						case "dangerouslySetInnerHTML":
							if (d != null) throw Error(a(137, t));
							break;
						default: $(e, t, r, d, n, null);
					}
				}
				ri(e, o, c, l, u, s, i, !1);
				return;
			case "select":
				for (i in Q("invalid", e), r = s = o = null, n) if (n.hasOwnProperty(i) && (c = n[i]) != null) switch (i) {
					case "value":
						o = c;
						break;
					case "defaultValue":
						s = c;
						break;
					case "multiple": r = c;
					default: $(e, t, i, c, n, null);
				}
				t = o, n = s, e.multiple = !!r, t == null ? n != null && ai(e, !!r, n, !0) : ai(e, !!r, t, !1);
				return;
			case "textarea":
				for (s in Q("invalid", e), o = i = r = null, n) if (n.hasOwnProperty(s) && (c = n[s]) != null) switch (s) {
					case "value":
						r = c;
						break;
					case "defaultValue":
						i = c;
						break;
					case "children":
						o = c;
						break;
					case "dangerouslySetInnerHTML":
						if (c != null) throw Error(a(91));
						break;
					default: $(e, t, s, c, n, null);
				}
				si(e, r, i, o);
				return;
			case "option":
				for (l in n) n.hasOwnProperty(l) && (r = n[l]) != null && (l === "selected" ? e.selected = r && typeof r != "function" && typeof r != "symbol" : $(e, t, l, r, n, null));
				return;
			case "dialog":
				Q("beforetoggle", e), Q("toggle", e), Q("cancel", e), Q("close", e);
				break;
			case "iframe":
			case "object":
				Q("load", e);
				break;
			case "video":
			case "audio":
				for (r = 0; r < o6.length; r++) Q(o6[r], e);
				break;
			case "image":
				Q("error", e), Q("load", e);
				break;
			case "details":
				Q("toggle", e);
				break;
			case "embed":
			case "source":
			case "link": Q("error", e), Q("load", e);
			case "area":
			case "base":
			case "br":
			case "col":
			case "hr":
			case "keygen":
			case "meta":
			case "param":
			case "track":
			case "wbr":
			case "menuitem":
				for (u in n) if (n.hasOwnProperty(u) && (r = n[u]) != null) switch (u) {
					case "children":
					case "dangerouslySetInnerHTML": throw Error(a(137, t));
					default: $(e, t, u, r, n, null);
				}
				return;
			default: if (fi(t)) {
				for (d in n) n.hasOwnProperty(d) && (r = n[d]) !== void 0 && S6(e, t, d, r, n, void 0);
				return;
			}
		}
		for (c in n) n.hasOwnProperty(c) && (r = n[c]) != null && $(e, t, c, r, n, null);
	}
	var w6 = {};
	function T6(e, t, n, r) {
		switch (t) {
			case "div":
			case "span":
			case "svg":
			case "path":
			case "a":
			case "g":
			case "p":
			case "li": break;
			case "input":
				var i = null, o = null, s = null, c = null, l = null, u = null, d = null;
				for (m in n) {
					var f = n[m];
					if (n.hasOwnProperty(m) && f != null) switch (m) {
						case "checked":
						case "value": break;
						case "defaultValue": l = f;
						default: r.hasOwnProperty(m) || $(e, t, m, null, r, f);
					}
				}
				for (var p in r) {
					var m = r[p];
					if (f = n[p], r.hasOwnProperty(p) && (m != null || f != null)) switch (p) {
						case "type":
							m !== f && (z = !0), o = m;
							break;
						case "name":
							m !== f && (z = !0), i = m;
							break;
						case "checked":
							m !== f && (z = !0), u = m;
							break;
						case "defaultChecked":
							m !== f && (z = !0), d = m;
							break;
						case "value":
							m !== f && (z = !0), s = m;
							break;
						case "defaultValue":
							m !== f && (z = !0), c = m;
							break;
						case "children":
						case "dangerouslySetInnerHTML":
							if (m != null) throw Error(a(137, t));
							break;
						default: m !== f && $(e, t, p, m, r, f);
					}
				}
				ni(e, s, c, l, u, d, o, i);
				return;
			case "select":
				for (o in m = s = c = p = null, n) if (l = n[o], n.hasOwnProperty(o) && l != null) switch (o) {
					case "value": break;
					case "multiple": m = l;
					default: r.hasOwnProperty(o) || $(e, t, o, null, r, l);
				}
				for (i in r) if (o = r[i], l = n[i], r.hasOwnProperty(i) && (o != null || l != null)) switch (i) {
					case "value":
						o !== l && (z = !0), p = o;
						break;
					case "defaultValue":
						o !== l && (z = !0), c = o;
						break;
					case "multiple": o !== l && (z = !0), s = o;
					default: o !== l && $(e, t, i, o, r, l);
				}
				t = c, n = s, r = m, p == null ? !!r != !!n && (t == null ? ai(e, !!n, n ? [] : "", !1) : ai(e, !!n, t, !0)) : ai(e, !!n, p, !1);
				return;
			case "textarea":
				for (c in m = p = null, n) if (i = n[c], n.hasOwnProperty(c) && i != null && !r.hasOwnProperty(c)) switch (c) {
					case "value":
					case "children": break;
					default: $(e, t, c, null, r, i);
				}
				for (s in r) if (i = r[s], o = n[s], r.hasOwnProperty(s) && (i != null || o != null)) switch (s) {
					case "value":
						i !== o && (z = !0), p = i;
						break;
					case "defaultValue":
						i !== o && (z = !0), m = i;
						break;
					case "children": break;
					case "dangerouslySetInnerHTML":
						if (i != null) throw Error(a(91));
						break;
					default: i !== o && $(e, t, s, i, r, o);
				}
				oi(e, p, m);
				return;
			case "option":
				for (var h in n) p = n[h], n.hasOwnProperty(h) && p != null && !r.hasOwnProperty(h) && (h === "selected" ? e.selected = !1 : $(e, t, h, null, r, p));
				for (l in r) p = r[l], m = n[l], r.hasOwnProperty(l) && p !== m && (p != null || m != null) && (l === "selected" ? (p !== m && (z = !0), e.selected = p && typeof p != "function" && typeof p != "symbol") : $(e, t, l, p, r, m));
				return;
			case "img":
			case "link":
			case "area":
			case "base":
			case "br":
			case "col":
			case "embed":
			case "hr":
			case "keygen":
			case "meta":
			case "param":
			case "source":
			case "track":
			case "wbr":
			case "menuitem":
				for (var g in n) p = n[g], n.hasOwnProperty(g) && p != null && !r.hasOwnProperty(g) && $(e, t, g, null, r, p);
				for (u in r) if (p = r[u], m = n[u], r.hasOwnProperty(u) && p !== m && (p != null || m != null)) switch (u) {
					case "children":
					case "dangerouslySetInnerHTML":
						if (p != null) throw Error(a(137, t));
						break;
					default: $(e, t, u, p, r, m);
				}
				return;
			default: if (fi(t)) {
				for (var _ in n) p = n[_], n.hasOwnProperty(_) && p !== void 0 && !r.hasOwnProperty(_) && S6(e, t, _, void 0, r, p);
				for (d in r) p = r[d], m = n[d], !r.hasOwnProperty(d) || p === m || p === void 0 && m === void 0 || S6(e, t, d, p, r, m);
				return;
			}
		}
		for (var v in n) p = n[v], n.hasOwnProperty(v) && p != null && !r.hasOwnProperty(v) && $(e, t, v, null, r, p);
		for (f in r) p = r[f], m = n[f], !r.hasOwnProperty(f) || p === m || p == null && m == null || $(e, t, f, p, r, m);
	}
	function E6(e) {
		switch (e) {
			case "css":
			case "script":
			case "font":
			case "img":
			case "image":
			case "input":
			case "link": return !0;
			default: return !1;
		}
	}
	function eb() {
		if (typeof performance.getEntriesByType == "function") {
			for (var e = 0, t = 0, n = performance.getEntriesByType("resource"), r = 0; r < n.length; r++) {
				var i = n[r], a = i.transferSize, o = i.initiatorType, s = i.duration;
				if (a && s && E6(o)) {
					for (o = 0, s = i.responseEnd, r += 1; r < n.length; r++) {
						var c = n[r], l = c.startTime;
						if (l > s) break;
						var u = c.transferSize, d = c.initiatorType;
						u && E6(d) && (c = c.responseEnd, o += u * (c < s ? 1 : (s - l) / (c - l)));
					}
					if (--r, t += 8 * (a + o) / (i.duration / 1e3), e++, 10 < e) break;
				}
			}
			if (0 < e) return t / e / 1e6;
		}
		return navigator.connection && typeof (e = navigator.connection.downlink) == "number" ? e : 5;
	}
	var tb = null, nb = null;
	function rb(e) {
		return e.nodeType === 9 ? e : e.ownerDocument;
	}
	function ib(e) {
		switch (e) {
			case "http://www.w3.org/2000/svg": return 1;
			case "http://www.w3.org/1998/Math/MathML": return 2;
			default: return 0;
		}
	}
	function ab(e, t) {
		if (e === 0) switch (t) {
			case "svg": return 1;
			case "math": return 2;
			default: return 0;
		}
		return e === 1 && t === "foreignObject" ? 0 : e;
	}
	function ob(e, t, n, r) {
		return n = rb(n).createElement(e), n[xn] = r, n[Sn] = t, C6(n, e, t), cr(n), n;
	}
	function sb(e, t) {
		return e === "textarea" || e === "noscript" || typeof t.children == "string" || typeof t.children == "number" || typeof t.children == "bigint" || typeof t.dangerouslySetInnerHTML == "object" && t.dangerouslySetInnerHTML !== null && t.dangerouslySetInnerHTML.__html != null;
	}
	var cb = null, lb = typeof setTimeout == "function" ? setTimeout : void 0, ub = typeof clearTimeout == "function" ? clearTimeout : void 0, db = typeof Promise == "function" ? Promise : void 0, fb = typeof requestAnimationFrame == "function" ? requestAnimationFrame : lb, pb = typeof queueMicrotask == "function" ? queueMicrotask : db === void 0 ? lb : function(e) {
		return db.resolve(null).then(e).catch(mb);
	};
	function mb(e) {
		setTimeout(function() {
			throw e;
		});
	}
	function hb(e) {
		return e === "head";
	}
	function gb(e, t) {
		var n = t, r = 0;
		do {
			var i = n.nextSibling;
			if (e.removeChild(n), i && i.nodeType === 8) {
				if ((n = i.data) === "/$" || n === "/&") {
					if (r === 0) {
						e.removeChild(i), w7(t);
						return;
					}
					r--;
				} else if (n === "$" || n === "$?" || n === "$~" || n === "$!" || n === "&") r++;
				else if (n === "html") lx(e.ownerDocument.documentElement);
				else if (n === "head") {
					n = e.ownerDocument.head, lx(n);
					for (var a = n.firstChild; a;) {
						var o = a.nextSibling, s = a.nodeName;
						a[tr] || s === "SCRIPT" || s === "STYLE" || s === "LINK" && a.rel.toLowerCase() === "stylesheet" || n.removeChild(a), a = o;
					}
				} else n === "body" && lx(e.ownerDocument.body);
			}
			n = i;
		} while (n);
		w7(t);
	}
	function _b(e, t) {
		var n = e;
		e = 0;
		do {
			var r = n.nextSibling;
			if (n.nodeType === 1 ? t ? (n._stashedDisplay = n.style.display, n.style.display = "none") : (n.style.display = n._stashedDisplay || "", n.getAttribute("style") === "" && n.removeAttribute("style")) : n.nodeType === 3 && (t ? (n._stashedText = n.nodeValue, n.nodeValue = "") : n.nodeValue = n._stashedText || ""), r && r.nodeType === 8) {
				if ((n = r.data) === "/$") {
					if (e === 0) break;
					e--;
				} else n !== "$" && n !== "$?" && n !== "$~" && n !== "$!" || e++;
			}
			n = r;
		} while (n);
	}
	function vb(e, t, n) {
		if (t = CSS.escape(t) === t ? t : "r-" + btoa(t).replace(/=/g, ""), e.style.viewTransitionName = t, n != null && (e.style.viewTransitionClass = n), (n = getComputedStyle(e)).display === "inline") {
			if ((t = e.getClientRects()).length === 1) var r = 1;
			else for (var i = r = 0; i < t.length; i++) {
				var a = t[i];
				0 < a.width && 0 < a.height && r++;
			}
			r === 1 && (e = e.style, e.display = t.length === 1 ? "inline-block" : "block", e.marginTop = "-" + n.paddingTop, e.marginBottom = "-" + n.paddingBottom);
		}
	}
	function yb(e, t) {
		e = e.style, t = t.style;
		var n = t == null ? null : t.hasOwnProperty("viewTransitionName") ? t.viewTransitionName : t.hasOwnProperty("view-transition-name") ? t["view-transition-name"] : null;
		e.viewTransitionName = n == null || typeof n == "boolean" ? "" : ("" + n).trim(), n = t == null ? null : t.hasOwnProperty("viewTransitionClass") ? t.viewTransitionClass : t.hasOwnProperty("view-transition-class") ? t["view-transition-class"] : null, e.viewTransitionClass = n == null || typeof n == "boolean" ? "" : ("" + n).trim(), e.display === "inline-block" && (t == null ? e.display = e.margin = "" : (n = t.display, e.display = n == null || typeof n == "boolean" ? "" : n, (n = t.margin) == null ? (n = t.hasOwnProperty("marginTop") ? t.marginTop : t["margin-top"], e.marginTop = n == null || typeof n == "boolean" ? "" : n, t = t.hasOwnProperty("marginBottom") ? t.marginBottom : t["margin-bottom"], e.marginBottom = t == null || typeof t == "boolean" ? "" : t) : e.margin = n));
	}
	function bb(e, t, n) {
		return n = n.ownerDocument.defaultView, {
			rect: e,
			abs: t.position === "absolute" || t.position === "fixed",
			clip: t.clipPath !== "none" || t.overflow !== "visible" || t.filter !== "none" || t.mask !== "none" || t.mask !== "none" || t.borderRadius !== "0px",
			view: 0 <= e.bottom && 0 <= e.right && e.top <= n.innerHeight && e.left <= n.innerWidth
		};
	}
	function xb(e) {
		return bb(e.getBoundingClientRect(), getComputedStyle(e), e);
	}
	function Sb(e) {
		var t = e.getBoundingClientRect();
		t = new DOMRect(t.x + 2e4, t.y + 2e4, t.width, t.height);
		var n = getComputedStyle(e);
		return bb(t, n, e);
	}
	function Cb(e) {
		return e.documentElement.clientHeight;
	}
	function wb(e) {
		this.addEventListener("load", e), this.addEventListener("error", e);
	}
	function Tb(e, t, n, r, i, a, o, s, c) {
		var l = t.nodeType === 9 ? t : t.ownerDocument;
		try {
			var u = l.startViewTransition({
				update: function() {
					var t = l.defaultView, n = t.navigation && t.navigation.transition, o = l.fonts.status;
					r();
					var s = [];
					if (o === "loaded" && (Cb(l), l.fonts.status === "loading" && s.push(l.fonts.ready)), o = s.length, e !== null) for (var c = e.suspenseyImages, u = 0, d = 0; d < c.length; d++) {
						var f = c[d];
						if (!f.complete) {
							var p = f.getBoundingClientRect();
							if (0 < p.bottom && 0 < p.right && p.top < t.innerHeight && p.left < t.innerWidth) {
								if ((u += o5(f)) > l5) {
									s.length = o;
									break;
								}
								f = new Promise(wb.bind(f)), s.push(f);
							}
						}
					}
					if (0 < s.length) return t = Promise.race([Promise.all(s), new Promise(function(e) {
						return setTimeout(e, 500);
					})]).then(i, i), (n ? Promise.allSettled([n.finished, t]) : t).then(a, a);
					if (i(), n) return n.finished.then(a, a);
					a();
				},
				types: n
			});
			l.__reactViewTransition = u;
			var d = [];
			return u.ready.then(function() {
				for (var e = l.documentElement.getAnimations({ subtree: !0 }), t = 0; t < e.length; t++) {
					var n = e[t], r = n.effect, i = r.pseudoElement;
					if (i != null && i.startsWith("::view-transition")) {
						d.push(n), n = r.getKeyframes();
						for (var a = i = void 0, s = !0, c = 0; c < n.length; c++) {
							var u = n[c], f = u.width;
							if (i === void 0) i = f;
							else if (i !== f) {
								s = !1;
								break;
							}
							if (f = u.height, a === void 0) a = f;
							else if (a !== f) {
								s = !1;
								break;
							}
							delete u.width, delete u.height, u.transform === "none" && delete u.transform;
						}
						s && i !== void 0 && a !== void 0 && (r.setKeyframes(n), (s = getComputedStyle(r.target, r.pseudoElement)).width !== i || s.height !== a) && (s = n[0], s.width = i, s.height = a, s = n[n.length - 1], s.width = i, s.height = a, r.setKeyframes(n));
					}
				}
				o();
			}, function(e) {
				l.__reactViewTransition === u && (l.__reactViewTransition = null);
				try {
					if (typeof e == "object" && e) switch (e.name) {
						case "InvalidStateError": (e.message === "View transition was skipped because document visibility state is hidden." || e.message === "Skipping view transition because document visibility state has become hidden." || e.message === "Skipping view transition because viewport size changed." || e.message === "Transition was aborted because of invalid state") && (e = null);
					}
					e !== null && c(e);
				} finally {
					r(), i(), o();
				}
			}), u.finished.finally(function() {
				for (var e = 0; e < d.length; e++) d[e].cancel();
				l.__reactViewTransition === u && (l.__reactViewTransition = null), s();
			}), u;
		} catch {
			return r(), i(), o(), null;
		}
	}
	function Eb(e, t) {
		this._scope = document.documentElement, this._selector = "::view-transition-" + e + "(" + t + ")";
	}
	Eb.prototype.animate = function(e, t) {
		return t = typeof t == "number" ? { duration: t } : w({}, t), t.pseudoElement = this._selector, this._scope.animate(e, t);
	}, Eb.prototype.getAnimations = function() {
		for (var e = this._scope, t = this._selector, n = e.getAnimations({ subtree: !0 }), r = [], i = 0; i < n.length; i++) {
			var a = n[i].effect;
			a !== null && a.target === e && a.pseudoElement === t && r.push(n[i]);
		}
		return r;
	}, Eb.prototype.getComputedStyle = function() {
		return getComputedStyle(this._scope, this._selector);
	};
	function e8(e) {
		return {
			name: e,
			group: new Eb("group", e),
			imagePair: new Eb("image-pair", e),
			old: new Eb("old", e),
			new: new Eb("new", e)
		};
	}
	function t8(e) {
		this._fragmentFiber = e, this._observers = this._eventListeners = null;
	}
	t8.prototype.addEventListener = function(e, t, n) {
		var r = null, i = null;
		if (!(n != null && typeof n != "boolean" && (r = n.signal || null) !== null && r.aborted)) {
			this._eventListeners === null && (this._eventListeners = []);
			var a = this._eventListeners;
			if (o8(a, e, t, n) === -1) {
				var o = this, s = t;
				n != null && typeof n != "boolean" && !0 === n.once && (s = function(r) {
					o.removeEventListener(e, t, n), typeof t == "function" ? t.call(this, r) : t.handleEvent(r);
				}), r !== null && (i = o.removeEventListener.bind(o, e, t, n), r.addEventListener("abort", i, { once: !0 }), i = r.removeEventListener.bind(r, "abort", i)), r = i8(n), a.push({
					type: e,
					listener: t,
					optionsOrUseCapture: n,
					attachedListener: s,
					cleanup: i
				}), f(this._fragmentFiber.child, !1, n8, e, s, r);
			}
			this._eventListeners = a;
		}
	};
	function n8(e, t, n, r) {
		return _(e).addEventListener(t, n, r), !1;
	}
	t8.prototype.removeEventListener = function(e, t, n) {
		var r = this._eventListeners;
		if (r !== null && (t = o8(r, e, t, n)) !== -1) {
			var i = r[t];
			n = i.attachedListener;
			var a = i.cleanup;
			i = i8(i.optionsOrUseCapture), f(this._fragmentFiber.child, !1, r8, e, n, i), r.splice(t, 1), a !== null && a();
		}
	};
	function r8(e, t, n, r) {
		return _(e).removeEventListener(t, n, r), !1;
	}
	function i8(e) {
		return e != null && typeof e != "boolean" && (!0 === e.once || e.signal instanceof AbortSignal) ? {
			capture: e.capture,
			passive: e.passive
		} : e;
	}
	function a8(e) {
		return e == null ? "c=0" : typeof e == "boolean" ? "c=" + (e ? "1" : "0") : "c=" + (e.capture ? "1" : "0");
	}
	function o8(e, t, n, r) {
		if (e.length === 0) return -1;
		r = a8(r);
		for (var i = 0; i < e.length; i++) {
			var a = e[i];
			if (a.type === t && a.listener === n && a8(a.optionsOrUseCapture) === r) return i;
		}
		return -1;
	}
	t8.prototype.dispatchEvent = function(e) {
		var t = p(this._fragmentFiber);
		if (t === null) return !0;
		t = _(t);
		var n = this._eventListeners;
		if (n !== null && 0 < n.length || !e.bubbles) {
			var r = t.nodeType === 9 ? t.createComment("") : document.createTextNode("");
			if (n) for (var i = 0; i < n.length; i++) {
				var a = n[i];
				r.addEventListener(a.type, a.attachedListener, i8(a.optionsOrUseCapture));
			}
			if (t.appendChild(r), e = r.dispatchEvent(e), n) for (i = 0; i < n.length; i++) a = n[i], r.removeEventListener(a.type, a.attachedListener, i8(a.optionsOrUseCapture));
			return t.removeChild(r), e;
		}
		return t.dispatchEvent(e);
	}, t8.prototype.focus = function(e) {
		f(this._fragmentFiber.child, !0, s8, e, void 0, void 0);
	};
	function s8(e, t) {
		return e.tag !== 6 && (e = _(e), ox(e, t));
	}
	t8.prototype.focusLast = function(e) {
		var t = [];
		f(this._fragmentFiber.child, !0, c8, t, void 0, void 0);
		for (var n = t.length - 1; 0 <= n && !s8(t[n], e); n--);
	};
	function c8(e, t) {
		return t.push(e), !1;
	}
	t8.prototype.blur = function() {
		var e = p(this._fragmentFiber);
		e !== null && (e = _(e), (e = rb(e).activeElement) !== null && f(this._fragmentFiber.child, !1, l8, e, void 0, void 0));
	};
	function l8(e, t) {
		return e.tag === 6 ? !1 : (e = _(e)) === t || e.contains(t) ? (t.blur(), !0) : !1;
	}
	t8.prototype.observeUsing = function(e) {
		this._observers === null && (this._observers = /* @__PURE__ */ new Set()), this._observers.add(e), f(this._fragmentFiber.child, !1, u8, e, void 0, void 0);
	};
	function u8(e, t) {
		return e.tag === 6 || (e = _(e), t.observe(e)), !1;
	}
	t8.prototype.unobserveUsing = function(e) {
		var t = this._observers;
		if (t !== null && t.has(e)) {
			t.delete(e), f(this._fragmentFiber.child, !1, d8, e, void 0, void 0);
			for (var n = t = 0; n < f8.length; n++) {
				var r = f8[n];
				r.fragmentInstance === this && r.observer === e ? e.unobserve(r.instance) : f8[t++] = r;
			}
			f8.length = t;
		}
	};
	function d8(e, t) {
		return e.tag === 6 || (e = _(e), t.unobserve(e)), !1;
	}
	var f8 = [], p8 = !1;
	function m8(e, t, n) {
		f8.push({
			fragmentInstance: e,
			observer: t,
			instance: n
		}), p8 || (p8 = !0, function(e) {
			fb(function() {
				fb(function(t) {
					return e(t);
				});
			});
		}(function() {
			p8 = !1;
			var e = f8;
			f8 = [];
			for (var t = 0; t < e.length; t++) {
				var n = e[t];
				n.observer.unobserve(n.instance);
			}
		}));
	}
	t8.prototype.getClientRects = function() {
		var e = [];
		return f(this._fragmentFiber.child, !1, h8, e, void 0, void 0), e;
	};
	function h8(e, t) {
		if (e.tag === 6) {
			e = e.stateNode;
			var n = e.ownerDocument.createRange();
			n.selectNodeContents(e), t.push.apply(t, n.getClientRects());
		} else e = _(e), t.push.apply(t, e.getClientRects());
		return !1;
	}
	t8.prototype.getRootNode = function(e) {
		var t = p(this._fragmentFiber);
		return t === null ? this : _(t).getRootNode(e);
	}, t8.prototype.compareDocumentPosition = function(e) {
		var t = p(this._fragmentFiber);
		if (t === null) return Node.DOCUMENT_POSITION_DISCONNECTED;
		var n = [];
		f(this._fragmentFiber.child, !1, c8, n, void 0, void 0);
		var r = _(t);
		if (n.length === 0) {
			if (n = r, m(this._fragmentFiber)) {
				e: {
					for (t = this._fragmentFiber.return; t !== null;) {
						if (t.tag === 4) {
							t = t.stateNode.containerInfo;
							break e;
						}
						if (t.tag === 3 || t.tag === 5 || t.tag === 27) break;
						t = t.return;
					}
					t = null;
				}
				t != null && (n = t);
			}
			t = this._fragmentFiber;
			var i = r = n.compareDocumentPosition(e);
			return n === e ? i = Node.DOCUMENT_POSITION_CONTAINS : r & Node.DOCUMENT_POSITION_CONTAINED_BY && ((n = h(t)[1]) === null ? i = Node.DOCUMENT_POSITION_PRECEDING : (e = _(n).compareDocumentPosition(e), i = e === 0 || e & Node.DOCUMENT_POSITION_FOLLOWING ? Node.DOCUMENT_POSITION_FOLLOWING : Node.DOCUMENT_POSITION_PRECEDING)), i |= Node.DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC;
		}
		t = _(n[0]), i = _(n[n.length - 1]);
		var a = m(this._fragmentFiber) ? t.parentElement : r;
		if (a == null) return Node.DOCUMENT_POSITION_DISCONNECTED;
		r = a.compareDocumentPosition(t) & Node.DOCUMENT_POSITION_CONTAINED_BY, a = a.compareDocumentPosition(i) & Node.DOCUMENT_POSITION_CONTAINED_BY;
		var o = t.compareDocumentPosition(e), s = i.compareDocumentPosition(e), c = o & Node.DOCUMENT_POSITION_CONTAINED_BY || s & Node.DOCUMENT_POSITION_CONTAINED_BY;
		return s = r && a && o & Node.DOCUMENT_POSITION_FOLLOWING && s & Node.DOCUMENT_POSITION_PRECEDING, (t = r && t === e || a && i === e || c || s ? Node.DOCUMENT_POSITION_CONTAINED_BY : !r && t === e || !a && i === e ? Node.DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC : o) & Node.DOCUMENT_POSITION_DISCONNECTED || t & Node.DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC || g8(t, this._fragmentFiber, n[0], n[n.length - 1], e) ? t : Node.DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC;
	};
	function g8(e, t, n, r, i) {
		var a = ir(i);
		if (e & Node.DOCUMENT_POSITION_CONTAINED_BY) {
			if (n = !!a) e: {
				for (; a !== null;) {
					if (a.tag === 7 && (a === t || a.alternate === t)) {
						n = !0;
						break e;
					}
					a = a.return;
				}
				n = !1;
			}
			return n;
		}
		if (e & Node.DOCUMENT_POSITION_CONTAINS) {
			if (a === null) return a = i.ownerDocument, i === a || i === a.documentElement || i === a.body;
			e: {
				for (a = t, t = p(t); a !== null;) {
					if (!(a.tag !== 5 && a.tag !== 3 && a.tag !== 27 || a !== t && a.alternate !== t)) {
						a = !0;
						break e;
					}
					a = a.return;
				}
				a = !1;
			}
			return a;
		}
		return e & Node.DOCUMENT_POSITION_PRECEDING ? ((t = !!a) && !(t = a === n) && ((t = C(n, a, S)) === null ? t = !1 : (f(t, !0, b, a, n), a = v, v = null, t = a !== null)), t) : e & Node.DOCUMENT_POSITION_FOLLOWING ? ((t = !!a) && !(t = a === r) && ((t = C(r, a, S)) === null ? t = !1 : (f(t, !0, x, a, r), a = v, y = v = null, t = a !== null)), t) : !1;
	}
	function _8(e, t) {
		var n = e.ownerDocument.createRange();
		n.selectNodeContents(e), e = n.getBoundingClientRect(), window.scrollTo(window.scrollX + e.left, t ? window.scrollY + e.top : window.scrollY + e.bottom - window.innerHeight);
	}
	t8.prototype.scrollIntoView = function(e) {
		if (typeof e == "object") throw Error(a(566));
		var t = [];
		f(this._fragmentFiber.child, !1, c8, t, void 0, void 0);
		var n = !1 !== e;
		if (t.length === 0) {
			var r = h(this._fragmentFiber);
			if ((r = n ? r[1] || r[0] || p(this._fragmentFiber) : r[0] || r[1]) === null) return;
			if (r.tag === 6) {
				e = _(r), _8(e, n);
				return;
			}
			if ((r = _(r)).nodeType !== 9) {
				if (r.nodeType === 11) {
					(n = "host" in r ? r.host : null) !== null && n.scrollIntoView(e);
					return;
				}
				r.scrollIntoView(e);
			}
		}
		for (r = n ? t.length - 1 : 0; r !== (n ? -1 : t.length);) {
			var i = t[r];
			i.tag === 6 ? (i = _(i), _8(i, n)) : _(i).scrollIntoView(e), r += n ? -1 : 1;
		}
	};
	function v8(e, t) {
		return e = _(e), y8(e, t), !1;
	}
	function y8(e, t) {
		e.reactFragments ??= /* @__PURE__ */ new Set(), e.reactFragments.add(t);
	}
	function b8(e, t) {
		var n = t._eventListeners;
		if (n !== null) for (var r = 0; r < n.length; r++) {
			var i = n[r];
			e.addEventListener(i.type, i.attachedListener, i8(i.optionsOrUseCapture));
		}
		e.nodeType !== 3 && ((n = t._observers) !== null && n.forEach(function(n) {
			for (var r = 0, i = 0; i < f8.length; i++) {
				var a = f8[i];
				(a.fragmentInstance !== t || a.observer !== n || a.instance !== e) && (f8[r++] = a);
			}
			f8.length = r, n.observe(e);
		}), y8(e, t));
	}
	function x8(e, t) {
		var n = t._eventListeners;
		if (n !== null) for (var r = 0; r < n.length; r++) {
			var i = n[r];
			e.removeEventListener(i.type, i.attachedListener, i8(i.optionsOrUseCapture));
		}
		e.nodeType !== 3 && ((n = t._observers) !== null && n.forEach(function(n) {
			typeof n.rootMargin == "string" ? m8(t, n, e) : n.unobserve(e);
		}), e.reactFragments != null && e.reactFragments.delete(t));
	}
	function S8(e) {
		var t = e.firstChild;
		for (t && t.nodeType === 10 && (t = t.nextSibling); t;) {
			var n = t;
			switch (t = t.nextSibling, n.nodeName) {
				case "HTML":
				case "HEAD":
				case "BODY":
					S8(n), rr(n);
					continue;
				case "SCRIPT":
				case "STYLE": continue;
				case "LINK": if (n.rel.toLowerCase() === "stylesheet") continue;
			}
			e.removeChild(n);
		}
	}
	function C8(e, t, n, r) {
		for (; e.nodeType === 1;) {
			var i = n;
			if (e.nodeName.toLowerCase() !== t.toLowerCase()) {
				if (!r && (e.nodeName !== "INPUT" || e.type !== "hidden")) break;
			} else if (!r) {
				if (t === "input" && e.type === "hidden") {
					var a = i.name == null ? null : "" + i.name;
					if (i.type === "hidden" && e.getAttribute("name") === a) return e;
				} else return e;
			} else if (!e[tr]) switch (t) {
				case "meta":
					if (!e.hasAttribute("itemprop")) break;
					return e;
				case "link":
					if ((a = e.getAttribute("rel")) === "stylesheet" && e.hasAttribute("data-precedence") || a !== i.rel || e.getAttribute("href") !== (i.href == null || i.href === "" ? null : i.href) || e.getAttribute("crossorigin") !== (i.crossOrigin == null ? null : i.crossOrigin) || e.getAttribute("title") !== (i.title == null ? null : i.title)) break;
					return e;
				case "style":
					if (e.hasAttribute("data-precedence")) break;
					return e;
				case "script":
					if (((a = e.getAttribute("src")) !== (i.src == null ? null : i.src) || e.getAttribute("type") !== (i.type == null ? null : i.type) || e.getAttribute("crossorigin") !== (i.crossOrigin == null ? null : i.crossOrigin)) && a && e.hasAttribute("async") && !e.hasAttribute("itemprop")) break;
					return e;
				default: return e;
			}
			if ((e = nx(e.nextSibling)) === null) break;
		}
		return null;
	}
	function w8(e, t, n) {
		if (t === "") return null;
		for (; e.nodeType !== 3;) if ((e.nodeType !== 1 || e.nodeName !== "INPUT" || e.type !== "hidden") && !n || (e = nx(e.nextSibling)) === null) return null;
		return e;
	}
	function T8(e, t) {
		for (; e.nodeType !== 8;) if ((e.nodeType !== 1 || e.nodeName !== "INPUT" || e.type !== "hidden") && !t || (e = nx(e.nextSibling)) === null) return null;
		return e;
	}
	function E8(e) {
		return e.data === "$?" || e.data === "$~";
	}
	function ex(e) {
		return e.data === "$!" || e.data === "$?" && e.ownerDocument.readyState !== "loading";
	}
	function tx(e, t) {
		var n = e.ownerDocument;
		if (e.data === "$~") e._reactRetry = t;
		else if (e.data !== "$?" || n.readyState !== "loading") t();
		else {
			var r = function() {
				t(), n.removeEventListener("DOMContentLoaded", r);
			};
			n.addEventListener("DOMContentLoaded", r), e._reactRetry = r;
		}
	}
	function nx(e) {
		for (; e != null; e = e.nextSibling) {
			var t = e.nodeType;
			if (t === 1 || t === 3) break;
			if (t === 8) {
				if ((t = e.data) === "$" || t === "$!" || t === "$?" || t === "$~" || t === "&" || t === "F!" || t === "F") break;
				if (t === "/$" || t === "/&") return null;
			}
		}
		return e;
	}
	var rx = null;
	function ix(e) {
		e = e.nextSibling;
		for (var t = 0; e;) {
			if (e.nodeType === 8) {
				var n = e.data;
				if (n === "/$" || n === "/&") {
					if (t === 0) return nx(e.nextSibling);
					t--;
				} else n !== "$" && n !== "$!" && n !== "$?" && n !== "$~" && n !== "&" || t++;
			}
			e = e.nextSibling;
		}
		return null;
	}
	function ax(e) {
		e = e.previousSibling;
		for (var t = 0; e;) {
			if (e.nodeType === 8) {
				var n = e.data;
				if (n === "$" || n === "$!" || n === "$?" || n === "$~" || n === "&") {
					if (t === 0) return e;
					t--;
				} else n !== "/$" && n !== "/&" || t++;
			}
			e = e.previousSibling;
		}
		return null;
	}
	function ox(e, t) {
		function n() {
			r = !0;
		}
		if (e.ownerDocument.activeElement === e) return !0;
		var r = !1;
		try {
			e.ownerDocument.addEventListener("focus", n, !0), (e.focus || HTMLElement.prototype.focus).call(e, t);
		} finally {
			e.ownerDocument.removeEventListener("focus", n, !0);
		}
		return r;
	}
	function sx(e, t, n) {
		switch (t = rb(n), e) {
			case "html":
				if (!(e = t.documentElement)) throw Error(a(452));
				return e;
			case "head":
				if (!(e = t.head)) throw Error(a(453));
				return e;
			case "body":
				if (!(e = t.body)) throw Error(a(454));
				return e;
			default: throw Error(a(451));
		}
	}
	function cx(e, t, n) {
		for (var r in n) {
			var i = n[r];
			n.hasOwnProperty(r) && i != null && $(e, t, r, null, w6, i);
		}
		n.dangerouslySetInnerHTML != null && (e.textContent = ""), e.onclick === gi && (e.onclick = null), rr(e);
	}
	function lx(e) {
		for (var t = e.attributes; t.length;) e.removeAttributeNode(t[0]);
		rr(e);
	}
	var ux = /* @__PURE__ */ new Map(), dx = /* @__PURE__ */ new Set();
	function fx(e) {
		if (typeof e.getRootNode == "function") {
			var t = e.getRootNode();
			if (t.nodeType === 9 || t.nodeType === 11) return t;
		}
		return e.nodeType === 9 ? e : e.ownerDocument;
	}
	var px = F.d;
	F.d = {
		f: function() {
			var e = px.f(), t = l4();
			return e || t;
		},
		r: function(e) {
			var t = ar(e);
			t !== null && t.tag === 5 && t.type === "form" ? Eh(t) : px.r(e);
		},
		D: function(e) {
			px.D(e), hx("dns-prefetch", e, null);
		},
		C: function(e, t) {
			px.C(e, t), hx("preconnect", e, t);
		},
		L: function(e, t, n) {
			px.L(e, t, n);
			var r = mx;
			if (r && e && t) {
				var i = "link[rel=\"preload\"][as=\"" + ti(t) + "\"]";
				t === "image" && n && n.imageSrcSet ? (i += "[imagesrcset=\"" + ti(n.imageSrcSet) + "\"]", typeof n.imageSizes == "string" && (i += "[imagesizes=\"" + ti(n.imageSizes) + "\"]")) : i += "[href=\"" + ti(e) + "\"]";
				var a = i;
				switch (t) {
					case "style":
						a = _x(e);
						break;
					case "script": a = xx(e);
				}
				if (!(ux.has(a) || (e = w({
					rel: "preload",
					href: t === "image" && n && n.imageSrcSet ? void 0 : e,
					as: t
				}, n), ux.set(a, e), r.querySelector(i) !== null || t === "style" && r.querySelector(vx(a)) || t === "script" && r.querySelector(Sx(a))))) {
					var o = r.createElement("link");
					C6(o, "link", e), t === "style" && (o[nr] = !0, o.onload = o.onerror = function() {
						lr(o);
					}), cr(o), r.head.appendChild(o);
				}
			}
		},
		m: function(e, t) {
			px.m(e, t);
			var n = mx;
			if (n && e) {
				var r = t && typeof t.as == "string" ? t.as : "script", i = "link[rel=\"modulepreload\"][as=\"" + ti(r) + "\"][href=\"" + ti(e) + "\"]", a = i;
				switch (r) {
					case "audioworklet":
					case "paintworklet":
					case "serviceworker":
					case "sharedworker":
					case "worker":
					case "script": a = xx(e);
				}
				if (!ux.has(a) && (e = w({
					rel: "modulepreload",
					href: e
				}, t), ux.set(a, e), n.querySelector(i) === null)) {
					switch (r) {
						case "audioworklet":
						case "paintworklet":
						case "serviceworker":
						case "sharedworker":
						case "worker":
						case "script": if (n.querySelector(Sx(a))) return;
					}
					r = n.createElement("link"), C6(r, "link", e), cr(r), n.head.appendChild(r);
				}
			}
		},
		X: function(e, t) {
			px.X(e, t);
			var n = mx;
			if (n && e) {
				var r = sr(n).hoistableScripts, i = xx(e), a = r.get(i);
				a || ((a = n.querySelector(Sx(i))) || (e = w({
					src: e,
					async: !0
				}, t), (t = ux.get(i)) && Ex(e, t), a = n.createElement("script"), cr(a), C6(a, "link", e), n.head.appendChild(a)), a = {
					type: "script",
					instance: a,
					count: 1,
					state: null
				}, r.set(i, a));
			}
		},
		S: function(e, t, n) {
			px.S(e, t, n);
			var r = mx;
			if (r && e) {
				var i = sr(r).hoistableStyles, a = _x(e);
				t ||= "default";
				var o = i.get(a);
				if (!o) {
					var s = {
						loading: 0,
						preload: null
					};
					if (o = r.querySelector(vx(a))) s.loading = 5;
					else {
						e = w({
							rel: "stylesheet",
							href: e,
							"data-precedence": t
						}, n), (n = ux.get(a)) && Tx(e, n);
						var c = o = r.createElement("link");
						cr(c), C6(c, "link", e), c._p = new Promise(function(e, t) {
							c.onload = e, c.onerror = t;
						}), c.addEventListener("load", function() {
							s.loading |= 1;
						}), c.addEventListener("error", function() {
							s.loading |= 2;
						}), s.loading |= 4, wx(o, t, r);
					}
					o = {
						type: "stylesheet",
						instance: o,
						count: 1,
						state: s
					}, i.set(a, o);
				}
			}
		},
		M: function(e, t) {
			px.M(e, t);
			var n = mx;
			if (n && e) {
				var r = sr(n).hoistableScripts, i = xx(e), a = r.get(i);
				a || ((a = n.querySelector(Sx(i))) || (e = w({
					src: e,
					async: !0,
					type: "module"
				}, t), (t = ux.get(i)) && Ex(e, t), a = n.createElement("script"), cr(a), C6(a, "link", e), n.head.appendChild(a)), a = {
					type: "script",
					instance: a,
					count: 1,
					state: null
				}, r.set(i, a));
			}
		}
	};
	var mx = typeof document > "u" ? null : document;
	function hx(e, t, n) {
		var r = mx;
		if (r && typeof t == "string" && t) {
			var i = ti(t);
			i = "link[rel=\"" + e + "\"][href=\"" + i + "\"]", typeof n == "string" && (i += "[crossorigin=\"" + n + "\"]"), dx.has(i) || (dx.add(i), e = {
				rel: e,
				crossOrigin: n,
				href: t
			}, r.querySelector(i) === null && (t = r.createElement("link"), C6(t, "link", e), cr(t), r.head.appendChild(t)));
		}
	}
	function gx(e, t, n, r) {
		var i = (i = xe.current) ? fx(i) : null;
		if (!i) throw Error(a(446));
		switch (e) {
			case "meta":
			case "title": return null;
			case "style": return typeof n.precedence == "string" && typeof n.href == "string" ? (n = _x(n.href), t = sr(i).hoistableStyles, (r = t.get(n)) || (r = {
				type: "style",
				instance: null,
				count: 0,
				state: null
			}, t.set(n, r)), r) : {
				type: "void",
				instance: null,
				count: 0,
				state: null
			};
			case "link":
				if (n.rel === "stylesheet" && typeof n.href == "string" && typeof n.precedence == "string") {
					e = _x(n.href);
					var o = sr(i).hoistableStyles, s = o.get(e);
					if (s || (i = i.ownerDocument || i, s = {
						type: "stylesheet",
						instance: null,
						count: 0,
						state: {
							loading: 0,
							preload: null
						}
					}, o.set(e, s), (o = i.querySelector(vx(e))) ? o._p || (s.instance = o, s.state.loading = 5) : ((o = ux.get(e)) || (o = {
						rel: "preload",
						as: "style",
						href: n.href,
						crossOrigin: n.crossOrigin,
						integrity: n.integrity,
						media: n.media,
						hrefLang: n.hrefLang,
						referrerPolicy: n.referrerPolicy
					}, ux.set(e, o)), bx(i, e, o, s.state))), t && r === null) throw Error(a(528, ""));
					return s;
				}
				if (t && r !== null) throw Error(a(529, ""));
				return null;
			case "script": return t = n.async, typeof (n = n.src) == "string" && t && typeof t != "function" && typeof t != "symbol" ? (n = xx(n), t = sr(i).hoistableScripts, (r = t.get(n)) || (r = {
				type: "script",
				instance: null,
				count: 0,
				state: null
			}, t.set(n, r)), r) : {
				type: "void",
				instance: null,
				count: 0,
				state: null
			};
			default: throw Error(a(444, e));
		}
	}
	function _x(e) {
		return "href=\"" + ti(e) + "\"";
	}
	function vx(e) {
		return "link[rel=\"stylesheet\"][" + e + "]";
	}
	function yx(e) {
		return w({}, e, {
			"data-precedence": e.precedence,
			precedence: null
		});
	}
	function bx(e, t, n, r) {
		if (t = e.querySelector("link[rel=\"preload\"][as=\"style\"][" + t + "]")) {
			if (!0 !== t[nr]) {
				r.loading = 1;
				return;
			}
		} else t = e.createElement("link"), t[nr] = !0, t.onload = t.onerror = lr.bind(null, t), C6(t, "link", n), cr(t), e.head.appendChild(t);
		r.preload = t, t.addEventListener("load", function() {
			return r.loading |= 1;
		}), t.addEventListener("error", function() {
			return r.loading |= 2;
		});
	}
	function xx(e) {
		return "[src=\"" + ti(e) + "\"]";
	}
	function Sx(e) {
		return "script[async]" + e;
	}
	function Cx(e, t, n) {
		if (t.count++, t.instance === null) switch (t.type) {
			case "style":
				var r = e.querySelector("style[data-href~=\"" + ti(n.href) + "\"]");
				if (r) return t.instance = r, cr(r), r;
				var i = w({}, n, {
					"data-href": n.href,
					"data-precedence": n.precedence,
					href: null,
					precedence: null
				});
				return r = (e.ownerDocument || e).createElement("style"), cr(r), C6(r, "style", i), wx(r, n.precedence, e), t.instance = r;
			case "stylesheet":
				i = _x(n.href);
				var o = e.querySelector(vx(i));
				if (o) return t.state.loading |= 4, t.instance = o, cr(o), o;
				r = yx(n), (i = ux.get(i)) && Tx(r, i), o = (e.ownerDocument || e).createElement("link"), cr(o);
				var s = o;
				return s._p = new Promise(function(e, t) {
					s.onload = e, s.onerror = t;
				}), C6(o, "link", r), t.state.loading |= 4, wx(o, n.precedence, e), t.instance = o;
			case "script": return o = xx(n.src), (i = e.querySelector(Sx(o))) ? (t.instance = i, cr(i), i) : (r = n, (i = ux.get(o)) && (r = w({}, n), Ex(r, i)), e = e.ownerDocument || e, i = e.createElement("script"), cr(i), C6(i, "link", r), e.head.appendChild(i), t.instance = i);
			case "void": return null;
			default: throw Error(a(443, t.type));
		}
		else t.type === "stylesheet" && !(t.state.loading & 4) && (r = t.instance, t.state.loading |= 4, wx(r, n.precedence, e));
		return t.instance;
	}
	function wx(e, t, n) {
		for (var r = n.querySelectorAll("link[rel=\"stylesheet\"][data-precedence],style[data-precedence]"), i = r.length ? r[r.length - 1] : null, a = i, o = 0; o < r.length; o++) {
			var s = r[o];
			if (s.dataset.precedence === t) a = s;
			else if (a !== i) break;
		}
		a ? a.parentNode.insertBefore(e, a.nextSibling) : (t = n.nodeType === 9 ? n.head : n).insertBefore(e, t.firstChild);
	}
	function Tx(e, t) {
		e.crossOrigin ??= t.crossOrigin, e.referrerPolicy ??= t.referrerPolicy, e.title ??= t.title;
	}
	function Ex(e, t) {
		e.crossOrigin ??= t.crossOrigin, e.referrerPolicy ??= t.referrerPolicy, e.integrity ??= t.integrity;
	}
	var e5 = null;
	function t5(e, t, n) {
		if (e5 === null) {
			var r = /* @__PURE__ */ new Map(), i = e5 = /* @__PURE__ */ new Map();
			i.set(n, r);
		} else i = e5, (r = i.get(n)) || (r = /* @__PURE__ */ new Map(), i.set(n, r));
		if (r.has(e)) return r;
		for (r.set(e, null), n = n.getElementsByTagName(e), i = 0; i < n.length; i++) {
			var a = n[i];
			if (!(a[tr] || a[xn] || e === "link" && a.getAttribute("rel") === "stylesheet") && a.namespaceURI !== "http://www.w3.org/2000/svg") {
				var o = a.getAttribute(t) || "";
				o = e + o;
				var s = r.get(o);
				s ? s.push(a) : r.set(o, [a]);
			}
		}
		return r;
	}
	function n5(e, t, n) {
		(e = e.ownerDocument || e).head.insertBefore(n, t === "title" ? e.querySelector("head > title") : null);
	}
	function r5(e, t, n) {
		if (n === 1 || t.itemProp != null) return !1;
		switch (e) {
			case "meta":
			case "title": return !0;
			case "style":
				if (typeof t.precedence != "string" || typeof t.href != "string" || t.href === "") break;
				return !0;
			case "link":
				if (typeof t.rel != "string" || typeof t.href != "string" || t.href === "" || t.onLoad || t.onError) break;
				return t.rel !== "stylesheet" || (e = t.disabled, typeof t.precedence == "string" && e == null);
			case "script": if (t.async && typeof t.async != "function" && typeof t.async != "symbol" && !t.onLoad && !t.onError && t.src && typeof t.src == "string") return !0;
		}
		return !1;
	}
	function i5(e, t) {
		return e === "img" && t.src != null && t.src !== "" && t.onLoad == null && t.loading !== "lazy";
	}
	function a5(e) {
		return !(e.type === "stylesheet" && !(e.state.loading & 3));
	}
	function o5(e) {
		return (e.width || 100) * (e.height || 100) * (typeof devicePixelRatio == "number" ? devicePixelRatio : 1) * .25;
	}
	function s5(e, t) {
		typeof t.decode == "function" && (e.imgCount++, t.complete || (e.imgBytes += o5(t), e.suspenseyImages.push(t)), e = p5.bind(e), t.decode().then(e, e));
	}
	function c5(e, t, n, r) {
		if (n.type === "stylesheet" && (typeof r.media != "string" || !1 !== matchMedia(r.media).matches) && !(n.state.loading & 4)) {
			if (n.instance === null) {
				var i = _x(r.href), a = t.querySelector(vx(i));
				if (a) {
					typeof (t = a._p) == "object" && t && typeof t.then == "function" && (e.count++, e = f5.bind(e), t.then(e, e)), n.state.loading |= 4, n.instance = a, cr(a);
					return;
				}
				a = t.ownerDocument || t, r = yx(r), (i = ux.get(i)) && Tx(r, i), a = a.createElement("link"), cr(a);
				var o = a;
				o._p = new Promise(function(e, t) {
					o.onload = e, o.onerror = t;
				}), C6(a, "link", r), n.instance = a;
			}
			e.stylesheets === null && (e.stylesheets = /* @__PURE__ */ new Map()), e.stylesheets.set(n, t), (t = n.state.preload) && !(n.state.loading & 3) && (e.count++, n = f5.bind(e), t.addEventListener("load", n), t.addEventListener("error", n));
		}
	}
	var l5 = 0;
	function u5(e, t) {
		return e.stylesheets && e.count === 0 && h5(e, e.stylesheets), 0 < e.count || 0 < e.imgCount ? function(n) {
			var r = setTimeout(function() {
				if (e.stylesheets && h5(e, e.stylesheets), e.unsuspend) {
					var t = e.unsuspend;
					e.unsuspend = null, t();
				}
			}, 6e4 + t);
			0 < e.imgBytes && l5 === 0 && (l5 = 62500 * eb());
			var i = setTimeout(function() {
				if (e.waitingForImages = !1, e.count === 0 && (e.stylesheets && h5(e, e.stylesheets), e.unsuspend)) {
					var t = e.unsuspend;
					e.unsuspend = null, t();
				}
			}, (e.imgBytes > l5 ? 50 : 800) + t);
			return e.unsuspend = n, function() {
				e.unsuspend = null, clearTimeout(r), clearTimeout(i);
			};
		} : null;
	}
	function d5(e) {
		if (e.count === 0 && (e.imgCount === 0 || !e.waitingForImages)) {
			if (e.stylesheets) h5(e, e.stylesheets);
			else if (e.unsuspend) {
				var t = e.unsuspend;
				e.unsuspend = null, t();
			}
		}
	}
	function f5() {
		this.count--, d5(this);
	}
	function p5() {
		this.imgCount--, d5(this);
	}
	var m5 = null;
	function h5(e, t) {
		e.stylesheets = null, e.unsuspend !== null && (e.count++, m5 = /* @__PURE__ */ new Map(), t.forEach(g5, e), m5 = null, f5.call(e));
	}
	function g5(e, t) {
		if (!(t.state.loading & 4)) {
			var n = m5.get(e);
			if (n) var r = n.get(null);
			else {
				n = /* @__PURE__ */ new Map(), m5.set(e, n);
				for (var i = e.querySelectorAll("link[data-precedence],style[data-precedence]"), a = 0; a < i.length; a++) {
					var o = i[a];
					(o.nodeName === "LINK" || o.getAttribute("media") !== "not all") && (n.set(o.dataset.precedence, o), r = o);
				}
				r && n.set(null, r);
			}
			i = t.instance, o = i.getAttribute("data-precedence"), (a = n.get(o) || r) === r && n.set(null, i), n.set(o, i), this.count++, r = f5.bind(this), i.addEventListener("load", r), i.addEventListener("error", r), a ? a.parentNode.insertBefore(i, a.nextSibling) : (e = e.nodeType === 9 ? e.head : e).insertBefore(i, e.firstChild), t.state.loading |= 4;
		}
	}
	var _5 = {
		$$typeof: A,
		Provider: null,
		Consumer: null,
		_currentValue: me,
		_currentValue2: me,
		_threadCount: 0
	};
	function v5(e, t, n, r, i, a, o, s, c) {
		this.tag = 1, this.containerInfo = e, this.pingCache = this.current = this.pendingChildren = null, this.timeoutHandle = -1, this.callbackNode = this.next = this.pendingContext = this.context = this.cancelPendingCommit = null, this.callbackPriority = 0, this.expirationTimes = cn(-1), this.entangledLanes = this.shellSuspendCounter = this.errorRecoveryDisabledLanes = this.expiredLanes = this.warmLanes = this.pingedLanes = this.suspendedLanes = this.pendingLanes = 0, this.entanglements = cn(0), this.hiddenUpdates = cn(null), this.identifierPrefix = r, this.onUncaughtError = i, this.onCaughtError = a, this.onRecoverableError = o, this.pooledCache = null, this.pooledCacheLanes = 0, this.formState = c, this.transitionTypes = null, this.incompleteTransitions = /* @__PURE__ */ new Map();
	}
	function y5(e, t, n, r, i, a, o, s, c, l, u, d) {
		return e = new v5(e, t, n, o, c, l, u, d, s), t = 1, !0 === a && (t |= 24), a = rl(3, null, null, t), e.current = a, a.stateNode = e, t = nd(), t.refCount++, e.pooledCache = t, t.refCount++, a.memoizedState = {
			element: r,
			isDehydrated: n,
			cache: t
		}, df(a), e;
	}
	function b5(e, t, n, r, i, a) {
		i = function(e) {
			return e ? e = tl : tl;
		}(i), r.context === null ? r.context = i : r.pendingContext = i, r = pf(t), r.payload = { element: n }, (a = a === void 0 ? null : a) !== null && (r.callback = a), (n = mf(e, r, t)) !== null && (i4(n, e, t), hf(n, e, t));
	}
	function x5(e, t) {
		if ((e = e.memoizedState) !== null && e.dehydrated !== null) {
			var n = e.retryLane;
			e.retryLane = n !== 0 && n < t ? n : t;
		}
	}
	function S5(e, t) {
		x5(e, t), (e = e.alternate) && x5(e, t);
	}
	function C5(e) {
		if (e.tag === 13 || e.tag === 31) {
			var t = Tc(e, 67108864);
			t !== null && i4(t, e, 67108864), S5(e, 67108864);
		}
	}
	function w5(e) {
		if (e.tag === 13 || e.tag === 31) {
			var t = t4();
			t = mn(t);
			var n = Tc(e, t);
			n !== null && i4(n, e, t), S5(e, t);
		}
	}
	var T5 = !0;
	function E5(e, t, n, r) {
		var i = P.T;
		P.T = null;
		var a = F.p;
		try {
			F.p = 2, t7(e, t, n, r);
		} finally {
			F.p = a, P.T = i;
		}
	}
	function e7(e, t, n, r) {
		var i = P.T;
		P.T = null;
		var a = F.p;
		try {
			F.p = 8, t7(e, t, n, r);
		} finally {
			F.p = a, P.T = i;
		}
	}
	function t7(e, t, n, r) {
		if (T5) {
			var i = n7(r);
			if (i === null) p6(e, t, r, r7, n), m7(e, r);
			else if (g7(i, e, t, n, r)) r.stopPropagation();
			else if (m7(e, r), t & 4 && -1 < p7.indexOf(e)) {
				for (; i !== null;) {
					var a = ar(i);
					if (a !== null) switch (a.tag) {
						case 3:
							if ((a = a.stateNode).current.memoizedState.isDehydrated) {
								var o = tn(a.pendingLanes);
								if (o !== 0) {
									var s = a;
									for (s.pendingLanes |= 2, s.entangledLanes |= 2; o;) {
										var c = 1 << 31 - Ct(o);
										s.entanglements[1] |= c, o &= ~c;
									}
									x3(a), !(K & 6) && (p2 = dt() + 500, S3(0, !1));
								}
							}
							break;
						case 31:
						case 13: (s = Tc(a, 2)) !== null && i4(s, a, 2), l4(), S5(a, 2);
					}
					if ((a = n7(r)) === null && p6(e, t, r, r7, n), a === i) break;
					i = a;
				}
				i !== null && r.stopPropagation();
			} else p6(e, t, r, null, n);
		}
	}
	function n7(e) {
		return e = vi(e), i7(e);
	}
	var r7 = null;
	function i7(e) {
		if (r7 = null, (e = ir(e)) !== null) {
			var t = o(e);
			if (t === null) e = null;
			else {
				var n = t.tag;
				if (n === 13) {
					if ((e = s(t)) !== null) return e;
					e = null;
				} else if (n === 31) {
					if ((e = c(t)) !== null) return e;
					e = null;
				} else if (n === 3) {
					if (t.stateNode.current.memoizedState.isDehydrated) return t.tag === 3 ? t.stateNode.containerInfo : null;
					e = null;
				} else t !== e && (e = null);
			}
		}
		return r7 = e, null;
	}
	function a7(e) {
		switch (e) {
			case "beforetoggle":
			case "cancel":
			case "click":
			case "close":
			case "contextmenu":
			case "copy":
			case "cut":
			case "auxclick":
			case "dblclick":
			case "dragend":
			case "dragstart":
			case "drop":
			case "focusin":
			case "focusout":
			case "input":
			case "invalid":
			case "keydown":
			case "keypress":
			case "keyup":
			case "mousedown":
			case "mouseup":
			case "paste":
			case "pause":
			case "play":
			case "pointercancel":
			case "pointerdown":
			case "pointerup":
			case "ratechange":
			case "reset":
			case "seeked":
			case "submit":
			case "toggle":
			case "touchcancel":
			case "touchend":
			case "touchstart":
			case "volumechange":
			case "change":
			case "selectionchange":
			case "textInput":
			case "compositionstart":
			case "compositionend":
			case "compositionupdate":
			case "beforeblur":
			case "afterblur":
			case "beforeinput":
			case "blur":
			case "fullscreenchange":
			case "fullscreenerror":
			case "focus":
			case "hashchange":
			case "popstate":
			case "select":
			case "selectstart": return 2;
			case "drag":
			case "dragenter":
			case "dragexit":
			case "dragleave":
			case "dragover":
			case "mousemove":
			case "mouseout":
			case "mouseover":
			case "pointermove":
			case "pointerout":
			case "pointerover":
			case "resize":
			case "scroll":
			case "touchmove":
			case "wheel":
			case "mouseenter":
			case "mouseleave":
			case "pointerenter":
			case "pointerleave": return 8;
			case "message": switch (ft()) {
				case pt: return 2;
				case mt: return 8;
				case ht:
				case gt: return 32;
				case _t: return 268435456;
				default: return 32;
			}
			default: return 32;
		}
	}
	var o7 = !1, s7 = null, c7 = null, l7 = null, u7 = /* @__PURE__ */ new Map(), d7 = /* @__PURE__ */ new Map(), f7 = [], p7 = "mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");
	function m7(e, t) {
		switch (e) {
			case "focusin":
			case "focusout":
				s7 = null;
				break;
			case "dragenter":
			case "dragleave":
				c7 = null;
				break;
			case "mouseover":
			case "mouseout":
				l7 = null;
				break;
			case "pointerover":
			case "pointerout":
				u7.delete(t.pointerId);
				break;
			case "gotpointercapture":
			case "lostpointercapture": d7.delete(t.pointerId);
		}
	}
	function h7(e, t, n, r, i, a) {
		return e === null || e.nativeEvent !== a ? (e = {
			blockedOn: t,
			domEventName: n,
			eventSystemFlags: r,
			nativeEvent: a,
			targetContainers: [i]
		}, t !== null && (t = ar(t)) !== null && C5(t), e) : (e.eventSystemFlags |= r, t = e.targetContainers, i !== null && t.indexOf(i) === -1 && t.push(i), e);
	}
	function g7(e, t, n, r, i) {
		switch (t) {
			case "focusin": return s7 = h7(s7, e, t, n, r, i), !0;
			case "dragenter": return c7 = h7(c7, e, t, n, r, i), !0;
			case "mouseover": return l7 = h7(l7, e, t, n, r, i), !0;
			case "pointerover":
				var a = i.pointerId;
				return u7.set(a, h7(u7.get(a) || null, e, t, n, r, i)), !0;
			case "gotpointercapture": return a = i.pointerId, d7.set(a, h7(d7.get(a) || null, e, t, n, r, i)), !0;
		}
		return !1;
	}
	function _7(e) {
		var t = ir(e.target);
		if (t !== null) {
			var n = o(t);
			if (n !== null) {
				if ((t = n.tag) === 13) {
					if ((t = s(n)) !== null) {
						e.blockedOn = t, _n(e.priority, function() {
							w5(n);
						});
						return;
					}
				} else if (t === 31) {
					if ((t = c(n)) !== null) {
						e.blockedOn = t, _n(e.priority, function() {
							w5(n);
						});
						return;
					}
				} else if (t === 3 && n.stateNode.current.memoizedState.isDehydrated) {
					e.blockedOn = n.tag === 3 ? n.stateNode.containerInfo : null;
					return;
				}
			}
		}
		e.blockedOn = null;
	}
	function v7(e) {
		if (e.blockedOn !== null) return !1;
		for (var t = e.targetContainers; 0 < t.length;) {
			var n = n7(e.nativeEvent);
			if (n === null) {
				n = e.nativeEvent;
				var r = new n.constructor(n.type, n);
				_i = r, n.target.dispatchEvent(r), _i = null;
			} else return (t = ar(n)) !== null && C5(t), e.blockedOn = n, !1;
			t.shift();
		}
		return !0;
	}
	function y7(e, t, n) {
		v7(e) && n.delete(t);
	}
	function b7() {
		o7 = !1, s7 !== null && v7(s7) && (s7 = null), c7 !== null && v7(c7) && (c7 = null), l7 !== null && v7(l7) && (l7 = null), u7.forEach(y7), d7.forEach(y7);
	}
	function x7(e, n) {
		e.blockedOn === n && (e.blockedOn = null, o7 || (o7 = !0, t.unstable_scheduleCallback(t.unstable_NormalPriority, b7)));
	}
	var S7 = null;
	function C7(e) {
		S7 !== e && (S7 = e, t.unstable_scheduleCallback(t.unstable_NormalPriority, function() {
			S7 === e && (S7 = null);
			for (var t = 0; t < e.length; t += 3) {
				var n = e[t], r = e[t + 1], i = e[t + 2];
				if (typeof r != "function") {
					if (i7(r || n) === null) continue;
					break;
				}
				var a = ar(n);
				a !== null && (e.splice(t, 3), t -= 3, wh(a, {
					pending: !0,
					data: i,
					method: n.method,
					action: r
				}, r, i));
			}
		}));
	}
	function w7(e) {
		function t(t) {
			return x7(t, e);
		}
		s7 !== null && x7(s7, e), c7 !== null && x7(c7, e), l7 !== null && x7(l7, e), u7.forEach(t), d7.forEach(t);
		for (var n = 0; n < f7.length; n++) {
			var r = f7[n];
			r.blockedOn === e && (r.blockedOn = null);
		}
		for (; 0 < f7.length && (n = f7[0]).blockedOn === null;) _7(n), n.blockedOn === null && f7.shift();
		if ((n = (e.ownerDocument || e).$$reactFormReplay) != null) for (r = 0; r < n.length; r += 3) {
			var i = n[r], a = n[r + 1], o = i[Sn] || null;
			if (typeof a == "function") o || C7(n);
			else if (o) {
				var s = null;
				if (a && a.hasAttribute("formAction")) {
					if (i = a, o = a[Sn] || null) s = o.formAction;
					else if (i7(i) !== null) continue;
				} else s = o.action;
				typeof s == "function" ? n[r + 1] = s : (n.splice(r, 3), r -= 3), C7(n);
			}
		}
	}
	function T7() {
		function e(e) {
			e.canIntercept && e.info === "react-transition" && e.intercept({
				handler: function() {
					return new Promise(function(e) {
						return i = e;
					});
				},
				focusReset: "manual",
				scroll: "manual"
			});
		}
		function t() {
			i !== null && (i(), i = null), r || setTimeout(n, 20);
		}
		function n() {
			if (!r && !navigation.transition) {
				var e = navigation.currentEntry;
				e && e.url != null && navigation.navigate(e.url, {
					state: e.getState(),
					info: "react-transition",
					history: "replace"
				});
			}
		}
		if (typeof navigation == "object") {
			var r = !1, i = null;
			return navigation.addEventListener("navigate", e), navigation.addEventListener("navigatesuccess", t), navigation.addEventListener("navigateerror", t), setTimeout(n, 100), function() {
				r = !0, navigation.removeEventListener("navigate", e), navigation.removeEventListener("navigatesuccess", t), navigation.removeEventListener("navigateerror", t), i !== null && (i(), i = null);
			};
		}
	}
	function E7(e) {
		this._internalRoot = e;
	}
	e9.prototype.render = E7.prototype.render = function(e) {
		var t = this._internalRoot;
		if (t === null) throw Error(a(409));
		b5(t.current, t4(), e, t, null, null);
	}, e9.prototype.unmount = E7.prototype.unmount = function() {
		var e = this._internalRoot;
		if (e !== null) {
			this._internalRoot = null;
			var t = e.containerInfo;
			b5(e.current, 2, null, e, null, null), l4(), t[Cn] = null;
		}
	};
	function e9(e) {
		this._internalRoot = e;
	}
	e9.prototype.unstable_scheduleHydration = function(e) {
		if (e) {
			var t = gn();
			e = {
				blockedOn: null,
				target: e,
				priority: t
			};
			for (var n = 0; n < f7.length && t !== 0 && t < f7[n].priority; n++);
			f7.splice(n, 0, e), n === 0 && _7(e);
		}
	};
	var t9 = r.version;
	if (t9 !== "19.3.1") throw Error(a(527, t9, "19.3.1"));
	F.findDOMNode = function(e) {
		var t = e._reactInternals;
		if (t === void 0) throw typeof e.render == "function" ? Error(a(188)) : (e = Object.keys(e).join(","), Error(a(268, e)));
		return e = u(t), e = e === null ? null : d(e), e = e === null ? null : e.stateNode;
	};
	var n9 = {
		bundleType: 0,
		version: "19.3.1",
		rendererPackageName: "react-dom",
		currentDispatcherRef: P,
		reconcilerVersion: "19.3.1"
	};
	if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ < "u") {
		var r9 = __REACT_DEVTOOLS_GLOBAL_HOOK__;
		if (!r9.isDisabled && r9.supportsFiber) try {
			bt = r9.inject(n9), xt = r9;
		} catch {}
	}
	e.createRoot = function(e, t) {
		if (!e || e.nodeType !== 1 && e.nodeType !== 9 && e.nodeType !== 11) throw Error(a(299));
		var n = !1, r = "", i = bg, o = xg, s = Sg;
		return t != null && (!0 === t.unstable_strictMode && (n = !0), t.identifierPrefix !== void 0 && (r = t.identifierPrefix), t.onUncaughtError !== void 0 && (i = t.onUncaughtError), t.onCaughtError !== void 0 && (o = t.onCaughtError), t.onRecoverableError !== void 0 && (s = t.onRecoverableError)), t = y5(e, 1, !1, null, null, n, r, null, i, o, s, T7), e[Cn] = t.current, d6(e), new E7(t);
	};
})), Sn = (/* @__PURE__ */ e(((e, t) => {
	function n() {
		if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ < "u" && typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE == "function") try {
			__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(n);
		} catch (e) {
			console.error(e);
		}
	}
	n(), t.exports = xn();
})))(), Cn = 1e4, wn = 128;
function Tn(e) {
	let t = [];
	for (let n of e) {
		let e = Math.floor((n.number - 1) / wn), r = t.at(-1);
		r?.id === e ? r.lines.push(n) : t.push({
			id: e,
			lines: [n]
		});
	}
	let n = (e) => t.map((n, r) => /* @__PURE__ */ x.jsx(er, {
		lines: n.lines,
		last: r === t.length - 1,
		numbers: e
	}, n.id));
	return {
		numbers: n(!0),
		text: n(!1)
	};
}
function En(e) {
	return e.map((e) => e.text).join("\n");
}
var er = r.memo(function({ lines: e, numbers: t, last: n }) {
	let r = t ? e.map((e) => e.number).join("\n") : En(e);
	return /* @__PURE__ */ x.jsx("span", { children: n ? r : r + "\n" });
}, (e, t) => e.numbers === t.numbers && e.last === t.last && e.lines.length === t.lines.length && e.lines.every((e, n) => e === t.lines[n]));
function tr({ config: e, transport: t, onBack: n }) {
	let [i, o] = r.useState([]), [s, c] = r.useState(e.tail ?? 1e3), [l, u] = r.useState(""), [f, p] = r.useState(!0), [m, h] = r.useState(null), [g, _] = r.useState(null), [v, y] = r.useState(!1), [b, S] = r.useState("connecting"), [C, w] = r.useState(""), [T, E] = r.useState(0), [ee, D] = r.useState(null), te = r.useRef([]), O = r.useRef(0), k = r.useRef(null), A = r.useRef(null), ne = e.appId || "";
	function re() {
		k.current !== null && cancelAnimationFrame(k.current), k.current = null, te.current = [], O.current = 0, o([]), h(null), _(null);
	}
	r.useEffect(() => {
		if (re(), S("connecting"), w(""), D(null), !ne || !e.namespace) {
			S("error"), w("An application and namespace are required to view driver logs.");
			return;
		}
		let n = !0, r = !1, i = !1, a;
		function c() {
			if (k.current = null, !n) return;
			let e = te.current, t = e.length === 1e4 ? O.current % Cn : 0;
			o(t ? e.slice(t).concat(e.slice(0, t)) : e.slice());
		}
		function l() {
			n && (i = !0, S("live"), w(""));
		}
		function u(e) {
			if (!n) return;
			let t = typeof e.data == "string" ? e.data : String(e.data), r = t.split(/\r?\n/);
			t.endsWith("\n") && r.pop();
			for (let e of r) {
				let t = O.current % Cn;
				te.current[t] = {
					number: ++O.current,
					text: e
				};
			}
			k.current === null && (k.current = requestAnimationFrame(c));
		}
		function f() {
			n && (r = !0, S("error"), w("The log connection failed. Check your connection and try reconnecting."));
		}
		function p(e) {
			n && (e.code === 1008 ? (S("error"), w("Logs are unavailable for this application, or you do not have access.")) : e.code === 1011 || e.code !== 1e3 && e.code !== 1005 ? (S("error"), w(i ? "The log stream was interrupted. Reconnect to try again." : "The log stream could not be opened. The logs may be unavailable, you may not have access, or the service may be unreachable.")) : r || (S("closed"), w("The log stream has ended. Reconnect to load the latest available logs.")), k.current !== null && (cancelAnimationFrame(k.current), c()));
		}
		try {
			a = t.openLogs(e.namespace, ne, s, e.driverUid);
		} catch (e) {
			S("error"), w(d(e));
			return;
		}
		return a.addEventListener("open", l), a.addEventListener("message", u), a.addEventListener("error", f), a.addEventListener("close", p), () => {
			n = !1, a.removeEventListener("open", l), a.removeEventListener("message", u), a.removeEventListener("error", f), a.removeEventListener("close", p), k.current !== null && cancelAnimationFrame(k.current), k.current = null, a.close();
		};
	}, [
		ne,
		e.namespace,
		e.driverUid,
		s,
		T,
		t
	]);
	let ie = i.at(-1)?.number ?? 0, M = ie - i.length, N = m?.lines ?? i, { visible: se, text: ce, numbers: le } = r.useMemo(() => {
		let e = l.toLowerCase(), t = e ? N.filter((t) => t.text.toLowerCase().includes(e)) : N;
		return {
			visible: t,
			...Tn(t)
		};
	}, [N, l]);
	r.useLayoutEffect(() => {
		f && !m && A.current && (A.current.scrollTop = A.current.scrollHeight);
	}, [
		se,
		f,
		m,
		v
	]);
	async function ue() {
		try {
			await navigator.clipboard.writeText(En(se)), D(`${se.length.toLocaleString()} visible log lines copied.`);
		} catch {
			D("Copy is unavailable in this browser. You can download the logs instead.");
		}
	}
	let de = [.../* @__PURE__ */ new Set([
		100,
		1e3,
		5e3,
		Cn,
		-1,
		s
	])], fe = a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(e.namespace)}`);
	return /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
		e.embedded ? /* @__PURE__ */ x.jsxs("button", {
			className: "back-link",
			onClick: n,
			children: [/* @__PURE__ */ x.jsx(j, { name: "back" }), "Applications"]
		}) : /* @__PURE__ */ x.jsxs("a", {
			className: "back-link",
			href: fe,
			children: [/* @__PURE__ */ x.jsx(j, { name: "back" }), "Applications"]
		}),
		/* @__PURE__ */ x.jsxs("header", {
			className: "page-heading logs-heading",
			children: [/* @__PURE__ */ x.jsxs("div", { children: [
				/* @__PURE__ */ x.jsx("div", {
					className: "eyebrow",
					children: "DRIVER OUTPUT"
				}),
				/* @__PURE__ */ x.jsxs("h1", {
					tabIndex: -1,
					children: ["Application logs", /* @__PURE__ */ x.jsx("span", {
						className: "heading-dot",
						children: "."
					})]
				}),
				/* @__PURE__ */ x.jsxs("p", {
					className: "log-identity",
					children: [
						/* @__PURE__ */ x.jsx("span", { children: ne || "No application selected" }),
						/* @__PURE__ */ x.jsx("span", {
							className: "identity-divider",
							children: "/"
						}),
						/* @__PURE__ */ x.jsx("span", { children: e.namespace })
					]
				})
			] }), /* @__PURE__ */ x.jsxs("span", {
				className: `connection-badge connection-${b}`,
				role: "status",
				children: [/* @__PURE__ */ x.jsx("span", { className: "status-dot" }), b === "live" ? "Live stream" : b === "connecting" ? "Connecting" : b === "closed" ? "Stream ended" : "Disconnected"]
			})]
		}),
		/* @__PURE__ */ x.jsxs("div", {
			className: "log-controls",
			children: [/* @__PURE__ */ x.jsxs("div", {
				className: "log-controls-group",
				children: [/* @__PURE__ */ x.jsxs("label", {
					className: "tail-control",
					htmlFor: "console-tail",
					children: ["Initial lines", /* @__PURE__ */ x.jsx("select", {
						id: "console-tail",
						value: s,
						onChange: (e) => c(Number(e.target.value)),
						children: de.map((e) => /* @__PURE__ */ x.jsx("option", {
							value: e,
							children: e <= 0 ? "All available" : e.toLocaleString()
						}, e))
					})]
				}), /* @__PURE__ */ x.jsxs("button", {
					className: `button button-secondary ${f ? "" : "button-active"}`,
					onClick: () => p((e) => !e),
					"aria-pressed": !f,
					children: [/* @__PURE__ */ x.jsx(j, { name: f ? "pause" : "play" }), f ? "Pause auto-scroll" : "Resume auto-scroll"]
				})]
			}), /* @__PURE__ */ x.jsxs("div", {
				className: "log-controls-group",
				children: [
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						"aria-pressed": !!m,
						onClick: () => h(m ? null : {
							lines: i,
							lastNumber: ie,
							dropped: M
						}),
						children: m ? "Return to live output" : "Freeze reading view"
					}),
					/* @__PURE__ */ x.jsxs("button", {
						className: "button button-secondary",
						onClick: () => E((e) => e + 1),
						disabled: b === "connecting",
						children: [/* @__PURE__ */ x.jsx(j, { name: "refresh" }), "Reconnect"]
					}),
					/* @__PURE__ */ x.jsxs("button", {
						className: "button button-secondary",
						onClick: () => void ue(),
						disabled: !se.length,
						children: [/* @__PURE__ */ x.jsx(j, { name: "copy" }), "Copy visible"]
					}),
					/* @__PURE__ */ x.jsxs("button", {
						className: "button button-secondary",
						onClick: function() {
							ae(En(i), `${ne.replace(/[^a-zA-Z0-9_.-]/g, "_") || "application"}.log`);
						},
						disabled: !i.length,
						children: [/* @__PURE__ */ x.jsx(j, { name: "download" }), "Download live buffer"]
					}),
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						disabled: !se.length,
						onClick: () => _(En(se)),
						children: "Prepare excerpt"
					})
				]
			})]
		}),
		m && /* @__PURE__ */ x.jsxs("p", {
			className: "notice notice-info",
			children: [
				"Reading view frozen.",
				" ",
				(ie - m.lastNumber).toLocaleString(),
				" new lines received · ",
				(M - m.dropped).toLocaleString(),
				" live-buffer lines discarded since freezing. Search and Copy visible use this snapshot."
			]
		}),
		C && /* @__PURE__ */ x.jsxs("div", {
			className: `notice ${b === "error" ? "notice-warning" : "notice-info"}`,
			role: b === "error" ? "alert" : "status",
			children: [/* @__PURE__ */ x.jsx(j, { name: b === "error" ? "alert" : "check" }), /* @__PURE__ */ x.jsx("span", { children: C })]
		}),
		ee && /* @__PURE__ */ x.jsxs("div", {
			className: "notice notice-info",
			role: "status",
			children: [/* @__PURE__ */ x.jsx("span", { children: ee }), /* @__PURE__ */ x.jsx("button", {
				className: "icon-button",
				"aria-label": "Dismiss notification",
				onClick: () => D(null),
				children: /* @__PURE__ */ x.jsx(j, { name: "close" })
			})]
		}),
		/* @__PURE__ */ x.jsxs("section", {
			className: "log-card",
			"aria-label": "Driver logs",
			children: [
				/* @__PURE__ */ x.jsxs("div", {
					className: "log-toolbar",
					children: [/* @__PURE__ */ x.jsxs("div", {
						className: "terminal-label",
						children: [
							/* @__PURE__ */ x.jsx(j, { name: "terminal" }),
							/* @__PURE__ */ x.jsx("span", { children: "Driver logs" }),
							/* @__PURE__ */ x.jsx("span", { className: "terminal-dot" })
						]
					}), /* @__PURE__ */ x.jsxs("div", {
						className: "log-search-controls",
						children: [
							/* @__PURE__ */ x.jsxs("label", {
								className: "search-field log-search",
								children: [
									/* @__PURE__ */ x.jsx(j, { name: "search" }),
									/* @__PURE__ */ x.jsx("span", {
										className: "sr-only",
										children: "Search logs"
									}),
									/* @__PURE__ */ x.jsx("input", {
										type: "search",
										placeholder: "Find in logs…",
										value: l,
										onChange: (e) => u(e.target.value)
									})
								]
							}),
							/* @__PURE__ */ x.jsxs("label", {
								className: "wrap-control",
								children: [/* @__PURE__ */ x.jsx("input", {
									type: "checkbox",
									checked: v,
									onChange: (e) => y(e.target.checked)
								}), "Wrap lines"]
							}),
							/* @__PURE__ */ x.jsx("button", {
								className: "log-clear",
								onClick: re,
								disabled: !i.length,
								children: "Clear"
							})
						]
					})]
				}),
				/* @__PURE__ */ x.jsx("div", {
					ref: A,
					className: `log-viewport ${v ? "log-wrap" : ""}`,
					tabIndex: 0,
					"aria-label": "Log output",
					onScroll: () => {
						let e = A.current;
						e && f && e.scrollHeight - e.scrollTop - e.clientHeight > 40 && p(!1);
					},
					children: se.length ? /* @__PURE__ */ x.jsxs("div", {
						className: "log-content",
						children: [/* @__PURE__ */ x.jsx("pre", {
							className: "log-numbers",
							"aria-hidden": "true",
							children: le
						}), /* @__PURE__ */ x.jsx("pre", {
							className: "log-text",
							"data-testid": "log-text",
							children: ce
						})]
					}) : /* @__PURE__ */ x.jsx("div", {
						className: "log-empty",
						children: l ? /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
							/* @__PURE__ */ x.jsx(j, { name: "search" }),
							/* @__PURE__ */ x.jsx("strong", { children: "No matching log lines" }),
							/* @__PURE__ */ x.jsx("span", { children: m ? "Try another search in this frozen snapshot." : "Try another search. New lines continue to arrive." })
						] }) : /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
							/* @__PURE__ */ x.jsx(j, { name: "terminal" }),
							/* @__PURE__ */ x.jsx("strong", { children: b === "connecting" ? "Opening the log stream…" : b === "live" ? "Waiting for log output" : "No log lines to display" }),
							/* @__PURE__ */ x.jsx("span", { children: b === "live" ? "New lines will appear here as the driver writes them." : "Use Reconnect to request available driver logs." })
						] })
					})
				}),
				/* @__PURE__ */ x.jsxs("div", {
					className: "log-footer",
					children: [/* @__PURE__ */ x.jsxs("span", { children: [
						se.length.toLocaleString(),
						" ",
						l ? "matching" : "visible",
						" /",
						" ",
						N.length.toLocaleString(),
						" ",
						m ? "snapshot" : "buffered",
						" lines",
						M > 0 ? ` · ${M.toLocaleString()} older lines discarded` : ""
					] }), /* @__PURE__ */ x.jsxs("span", { children: [
						m ? "Reading view frozen" : f ? "Following output" : "Auto-scroll paused",
						" ",
						"· Buffer limit ",
						Cn.toLocaleString()
					] })]
				})
			]
		}),
		/* @__PURE__ */ x.jsx("p", {
			className: "log-help",
			children: "Copy visible uses the current search and reading snapshot. Download live buffer includes all currently buffered lines, including lines hidden by search, and uses the application ID in its filename. Prepare excerpt lets you review and mask a bounded selection locally. Changing the tail limit, reconnecting or clearing starts a fresh buffer and ends a frozen reading view."
		}),
		g !== null && /* @__PURE__ */ x.jsx(oe, {
			text: g,
			onClose: () => _(null)
		})
	] });
}
// src/Runs.tsx
var nr = {
	q: "",
	from: "",
	to: ""
};
function rr(e) {
	if (!e) return "—";
	let t = new Date(e);
	return Number.isNaN(t.getTime()) ? "—" : t.toISOString().slice(0, 19).replace("T", " ") + " UTC";
}
function ir(e) {
	return e.disappeared_at ? "No longer observed" : "Seen in latest collection";
}
function ar(e) {
	return e?.endsWith("Z") ? e.slice(0, -1).replace("T", " ") + " UTC" : rr(e);
}
function or({ pinned: e, other: t, onClose: n }) {
	let [i, a] = r.useState(!1), o = [
		[
			"Last status",
			e.status,
			t.status
		],
		[
			"Pod observation",
			ir(e),
			ir(t)
		],
		[
			"Spark version",
			e.spark_version,
			t.spark_version
		],
		[
			"Image",
			e.image,
			t.image
		],
		[
			"Application ID",
			e.app_id,
			t.app_id
		],
		[
			"Driver pod",
			e.driver_pod,
			t.driver_pod
		],
		[
			"Created",
			ar(e.created_at),
			ar(t.created_at)
		],
		[
			"First seen",
			ar(e.first_seen),
			ar(t.first_seen)
		],
		[
			"Last seen",
			ar(e.last_seen),
			ar(t.last_seen)
		],
		[
			"No longer observed since",
			ar(e.disappeared_at),
			ar(t.disappeared_at)
		]
	], s = o.filter(([, e, t]) => e !== t);
	return /* @__PURE__ */ x.jsxs(ie, {
		title: "Compare recorded runs",
		className: "runs-comparison",
		onClose: n,
		children: [
			/* @__PURE__ */ x.jsxs("p", {
				className: "muted",
				children: [
					"Recorded snapshots in ",
					/* @__PURE__ */ x.jsx("strong", { children: e.namespace }),
					". Observation times reflect collector checks. They do not measure execution time."
				]
			}),
			/* @__PURE__ */ x.jsxs("div", {
				className: "runs-differences",
				children: [/* @__PURE__ */ x.jsxs("strong", { children: [
					s.length,
					" of ",
					o.length,
					" fields differ"
				] }), /* @__PURE__ */ x.jsxs("label", { children: [/* @__PURE__ */ x.jsx("input", {
					type: "checkbox",
					checked: i,
					onChange: (e) => a(e.target.checked)
				}), "Differences only"] })]
			}),
			/* @__PURE__ */ x.jsxs("table", { children: [
				/* @__PURE__ */ x.jsx("caption", {
					className: "sr-only",
					children: "Recorded driver metadata"
				}),
				/* @__PURE__ */ x.jsx("thead", { children: /* @__PURE__ */ x.jsxs("tr", { children: [/* @__PURE__ */ x.jsx("th", {
					scope: "col",
					children: "Run"
				}), [e, t].map((e, t) => /* @__PURE__ */ x.jsxs("th", {
					scope: "col",
					children: [
						/* @__PURE__ */ x.jsx("span", { children: t ? "Selected" : "Pinned" }),
						e.name,
						/* @__PURE__ */ x.jsx("small", {
							className: "mono",
							children: e.uid
						})
					]
				}, e.uid))] }) }),
				/* @__PURE__ */ x.jsx("tbody", { children: (i ? s : o).map(([e, t, n]) => /* @__PURE__ */ x.jsxs("tr", {
					className: t === n ? void 0 : "runs-different",
					children: [
						/* @__PURE__ */ x.jsxs("th", {
							scope: "row",
							children: [e, t !== n && /* @__PURE__ */ x.jsx("span", {
								className: "sr-only",
								children: " (different)"
							})]
						}),
						/* @__PURE__ */ x.jsx("td", { children: t || "—" }),
						/* @__PURE__ */ x.jsx("td", { children: n || "—" })
					]
				}, e)) })
			] })
		]
	});
}
function sr({ config: e, transport: t, namespaceEditable: n, onNamespaceChange: i }) {
	let [a, o] = r.useState(e.namespace), [s, l] = r.useState(""), [u, f] = r.useState("all"), [p, m] = r.useState(nr), [h, g] = r.useState(nr), _ = p.from && p.to && p.from > p.to, v = p.q.trim() !== h.q || p.from !== h.from || p.to !== h.to, [y, b] = r.useState([]), [S, C] = r.useState(null), [w, T] = r.useState(!1), [E, ee] = r.useState(null), [D, te] = r.useState(), [O, k] = r.useState(null), [A, ne] = r.useState(null), [re, M] = r.useState(null), [N, ae] = r.useState(null), oe = r.useRef(null), se = !!(e.runsEnabled && t.listRuns), ce = r.useCallback(async (n) => {
		n && oe.current || (oe.current?.abort(), oe.current = new AbortController());
		let r = oe.current;
		if (se && t.listRuns) {
			T(!0), ee(null), !n && t.runsConfig && t.runsConfig(r.signal).then((t) => {
				r.signal.aborted || ae(t.collection?.find((t) => t.namespace === e.namespace) ?? null);
			}).catch(() => {
				r.signal.aborted || ae(null);
			});
			try {
				let i = await t.listRuns({
					namespace: e.namespace,
					status: s,
					presence: u,
					...h,
					limit: 50,
					cursor: n,
					signal: r.signal
				});
				if (r.signal.aborted) return;
				b((e) => {
					let t = new Map((n ? e : []).map((e) => [`${e.namespace}/${e.uid}`, e]));
					for (let e of i.items) t.set(`${e.namespace}/${e.uid}`, e);
					return [...t.values()];
				}), C(i.next_cursor);
			} catch (e) {
				r.signal.aborted || (ee(d(e)), te(n));
			} finally {
				r.signal.aborted || T(!1);
			}
		}
	}, [
		e.namespace,
		s,
		u,
		h,
		t,
		se
	]);
	return r.useEffect(() => {
		ne(null);
	}, [e.namespace]), r.useEffect(() => (b([]), C(null), k(null), M(null), o(e.namespace), ce(), () => oe.current?.abort()), [ce, e.namespace]), se ? /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
		/* @__PURE__ */ x.jsxs("header", {
			className: "page-heading",
			children: [/* @__PURE__ */ x.jsxs("div", { children: [
				/* @__PURE__ */ x.jsx("div", {
					className: "eyebrow",
					children: "SPARK ON KUBERNETES"
				}),
				/* @__PURE__ */ x.jsxs("h1", { children: ["Recorded runs", /* @__PURE__ */ x.jsx("span", {
					className: "heading-dot",
					children: "."
				})] }),
				/* @__PURE__ */ x.jsx("p", {
					className: "page-description",
					children: "Keep a record after pods are removed. Status is the last observed phase."
				})
			] }), /* @__PURE__ */ x.jsxs("button", {
				className: "button button-secondary refresh-button",
				disabled: w,
				onClick: () => {
					ne(null), ce();
				},
				children: [/* @__PURE__ */ x.jsx(j, {
					name: "refresh",
					className: w ? "spinning" : ""
				}), "Refresh"]
			})]
		}),
		/* @__PURE__ */ x.jsxs("div", {
			className: "scope-bar",
			children: [n ? /* @__PURE__ */ x.jsxs("form", {
				className: "namespace-form",
				onSubmit: (e) => {
					e.preventDefault(), a.trim() && i(a.trim());
				},
				children: [
					/* @__PURE__ */ x.jsxs("label", {
						htmlFor: "runs-namespace",
						children: [/* @__PURE__ */ x.jsx(j, { name: "layers" }), "Namespace"]
					}),
					/* @__PURE__ */ x.jsx("input", {
						id: "runs-namespace",
						value: a,
						onChange: (e) => o(e.target.value),
						required: !0,
						maxLength: 63,
						pattern: "[a-z0-9](([a-z0-9]|-)*[a-z0-9])?",
						autoComplete: "off",
						spellCheck: !1
					}),
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-small button-secondary",
						type: "submit",
						disabled: !a.trim() || a.trim() === e.namespace,
						children: "Apply"
					})
				]
			}) : /* @__PURE__ */ x.jsxs("span", {
				className: "namespace-label",
				children: ["Namespace ", /* @__PURE__ */ x.jsx("strong", { children: e.namespace })]
			}), /* @__PURE__ */ x.jsx("span", {
				className: "muted",
				children: "Read-only metadata · refreshed on request"
			})]
		}),
		N?.namespace === e.namespace && !N.fresh && /* @__PURE__ */ x.jsxs("div", {
			className: "notice notice-warning",
			role: "status",
			children: [/* @__PURE__ */ x.jsx(j, { name: "alert" }), /* @__PURE__ */ x.jsxs("span", { children: [
				/* @__PURE__ */ x.jsxs("strong", { children: [
					"Collection for ",
					N.namespace,
					" is stale."
				] }),
				" ",
				"Records may not reflect current pods. Last successful collection:",
				" ",
				N.last_success ? rr(N.last_success) : "never",
				N.last_error && ` · last error: ${N.last_error.replace(/_/g, " ")}`,
				"."
			] })]
		}),
		/* @__PURE__ */ x.jsxs("section", {
			className: "applications-card",
			"aria-label": "Recorded runs",
			children: [
				/* @__PURE__ */ x.jsxs("div", {
					className: "table-toolbar runs-toolbar",
					children: [/* @__PURE__ */ x.jsx("h2", { children: "Run history" }), /* @__PURE__ */ x.jsxs("div", {
						className: "table-filters runs-filters",
						children: [
							/* @__PURE__ */ x.jsx("label", {
								htmlFor: "runs-status",
								children: "Last status"
							}),
							/* @__PURE__ */ x.jsxs("select", {
								id: "runs-status",
								value: s,
								onChange: (e) => l(e.target.value),
								children: [/* @__PURE__ */ x.jsx("option", {
									value: "",
									children: "All statuses"
								}), [
									"Pending",
									"Running",
									"Succeeded",
									"Failed",
									"Unknown"
								].map((e) => /* @__PURE__ */ x.jsx("option", { children: e }, e))]
							}),
							/* @__PURE__ */ x.jsx("label", {
								htmlFor: "runs-presence",
								children: "Pod observation"
							}),
							/* @__PURE__ */ x.jsxs("select", {
								id: "runs-presence",
								value: u,
								onChange: (e) => f(e.target.value),
								children: [
									/* @__PURE__ */ x.jsx("option", {
										value: "all",
										children: "All records"
									}),
									/* @__PURE__ */ x.jsx("option", {
										value: "present",
										children: "Seen in latest collection"
									}),
									/* @__PURE__ */ x.jsx("option", {
										value: "missing",
										children: "No longer observed"
									})
								]
							})
						]
					})]
				}),
				/* @__PURE__ */ x.jsxs("form", {
					className: "runs-search",
					role: "search",
					"aria-label": "Recorded runs",
					onSubmit: (e) => {
						e.preventDefault(), _ || g({
							...p,
							q: p.q.trim()
						});
					},
					children: [
						/* @__PURE__ */ x.jsxs("label", {
							className: "runs-query",
							children: ["Application ID or name", /* @__PURE__ */ x.jsx("input", {
								type: "search",
								maxLength: 256,
								placeholder: "Search recorded applications",
								spellCheck: !1,
								autoComplete: "off",
								value: p.q,
								onChange: (e) => m({
									...p,
									q: e.target.value
								})
							})]
						}),
						/* @__PURE__ */ x.jsxs("label", { children: ["First seen from (UTC)", /* @__PURE__ */ x.jsx("input", {
							type: "date",
							max: "9999-12-31",
							value: p.from,
							onChange: (e) => m({
								...p,
								from: e.target.value
							})
						})] }),
						/* @__PURE__ */ x.jsxs("label", { children: ["First seen through (UTC)", /* @__PURE__ */ x.jsx("input", {
							type: "date",
							max: "9999-12-31",
							value: p.to,
							"aria-invalid": !!_,
							"aria-describedby": _ ? "runs-date-error" : void 0,
							onChange: (e) => m({
								...p,
								to: e.target.value
							})
						})] }),
						/* @__PURE__ */ x.jsxs("div", {
							className: "runs-actions",
							children: [/* @__PURE__ */ x.jsxs("button", {
								type: "submit",
								className: "button button-secondary",
								disabled: !!_,
								children: [/* @__PURE__ */ x.jsx(j, { name: "search" }), "Search"]
							}), /* @__PURE__ */ x.jsx("button", {
								type: "button",
								className: "button button-secondary",
								onClick: () => {
									m(nr), g(nr), l(""), f("all");
								},
								children: "Reset filters"
							})]
						}),
						_ ? /* @__PURE__ */ x.jsx("p", {
							id: "runs-date-error",
							role: "alert",
							children: "The end date must be on or after the start date."
						}) : v ? /* @__PURE__ */ x.jsx("p", {
							className: "muted",
							role: "status",
							children: "Select Search to apply changes."
						}) : null
					]
				}),
				A && /* @__PURE__ */ x.jsxs("div", {
					className: "runs-pinned",
					children: [/* @__PURE__ */ x.jsxs("div", {
						role: "status",
						children: [
							/* @__PURE__ */ x.jsxs("strong", { children: ["Pinned for comparison · ", A.name] }),
							/* @__PURE__ */ x.jsx("div", {
								className: "mono",
								children: A.uid
							}),
							"Choose another run. This snapshot stays pinned across filters until you refresh."
						]
					}), /* @__PURE__ */ x.jsx("button", {
						type: "button",
						className: "button button-secondary button-small",
						onClick: () => ne(null),
						children: "Clear pin"
					})]
				}),
				E && /* @__PURE__ */ x.jsxs("div", {
					className: "notice notice-error",
					role: "alert",
					children: [/* @__PURE__ */ x.jsx("p", { children: E }), /* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						disabled: w,
						onClick: () => void ce(D),
						children: "Retry"
					})]
				}),
				w && !y.length && /* @__PURE__ */ x.jsxs("div", {
					className: "empty-state",
					role: "status",
					children: [/* @__PURE__ */ x.jsx("span", { className: "loading-ring" }), "Loading recorded runs…"]
				}),
				!w && !E && !y.length && /* @__PURE__ */ x.jsxs("div", {
					className: "empty-state",
					role: "status",
					children: [/* @__PURE__ */ x.jsx("h3", { children: "No recorded runs" }), /* @__PURE__ */ x.jsx("p", { children: "Try another filter or refresh after the recorder observes a driver pod." })]
				}),
				y.length > 0 && /* @__PURE__ */ x.jsx("div", {
					className: "table-scroll",
					children: /* @__PURE__ */ x.jsxs("table", {
						className: "application-table",
						children: [
							/* @__PURE__ */ x.jsxs("caption", {
								className: "sr-only",
								children: [
									"Recorded runs in ",
									e.namespace,
									"; status is the last observed phase."
								]
							}),
							/* @__PURE__ */ x.jsx("thead", { children: /* @__PURE__ */ x.jsxs("tr", { children: [
								/* @__PURE__ */ x.jsx("th", { children: "Compare" }),
								/* @__PURE__ */ x.jsx("th", { children: "Application" }),
								/* @__PURE__ */ x.jsx("th", { children: "Last status" }),
								/* @__PURE__ */ x.jsx("th", { children: "Pod observation" }),
								/* @__PURE__ */ x.jsx("th", { children: "First seen" }),
								/* @__PURE__ */ x.jsx("th", { children: "Last seen" })
							] }) }),
							/* @__PURE__ */ x.jsx("tbody", { children: y.map((t) => {
								let n = A && A.uid === t.uid && A.namespace === t.namespace, r = n ? "Unpin" : A ? "Compare" : "Pin";
								return /* @__PURE__ */ x.jsxs("tr", { children: [
									/* @__PURE__ */ x.jsx("td", {
										className: "runs-pin-cell",
										children: /* @__PURE__ */ x.jsx("button", {
											type: "button",
											className: `button button-small ${n ? "button-active" : "button-secondary"}`,
											"aria-label": `${r} ${t.name} (${t.uid})`,
											disabled: t.namespace !== e.namespace || !t.uid,
											onClick: () => {
												n ? ne(null) : A ? M(t) : ne(t);
											},
											children: r
										})
									}),
									/* @__PURE__ */ x.jsxs("td", { children: [/* @__PURE__ */ x.jsx("button", {
										className: "application-name",
										onClick: () => k(t),
										children: t.name
									}), /* @__PURE__ */ x.jsx("div", {
										className: "application-meta mono",
										children: t.app_id || t.driver_pod
									})] }),
									/* @__PURE__ */ x.jsx("td", { children: /* @__PURE__ */ x.jsx(ve, { status: t.status }) }),
									/* @__PURE__ */ x.jsx("td", { children: ir(t) }),
									/* @__PURE__ */ x.jsx("td", { children: rr(t.first_seen) }),
									/* @__PURE__ */ x.jsx("td", { children: rr(t.last_seen) })
								] }, `${t.namespace}/${t.uid}`);
							}) })
						]
					})
				}),
				/* @__PURE__ */ x.jsxs("div", {
					className: "table-footer",
					children: [/* @__PURE__ */ x.jsxs("span", { children: [
						y.length,
						" recorded ",
						y.length === 1 ? "run" : "runs",
						" loaded"
					] }), S && /* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						disabled: w,
						onClick: () => void ce(S),
						children: w ? "Loading…" : "Load more"
					})]
				})
			]
		}),
		A && re && /* @__PURE__ */ x.jsx(or, {
			pinned: A,
			other: re,
			onClose: () => M(null)
		}),
		O && /* @__PURE__ */ x.jsxs(ie, {
			title: O.name,
			onClose: () => k(null),
			children: [
				/* @__PURE__ */ x.jsx("p", {
					className: "notice",
					children: "This is a recorded snapshot. A missing pod does not establish that its application failed."
				}),
				/* @__PURE__ */ x.jsx("dl", {
					className: "run-details",
					children: [
						["Run identity", O.uid],
						["Namespace", O.namespace],
						["Application ID", O.app_id],
						["Driver pod", O.driver_pod],
						["Last status", O.status],
						["Image", O.image],
						["Spark version", O.spark_version],
						["Created", rr(O.created_at)],
						["First seen", rr(O.first_seen)],
						["Last seen", rr(O.last_seen)],
						["No longer observed since", rr(O.disappeared_at)]
					].map(([e, t]) => /* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: e }), /* @__PURE__ */ x.jsx("dd", { children: t || "—" })] }, e))
				}),
				!e.embedded && !O.disappeared_at && O.app_id && O.driver_pod && O.uid && /* @__PURE__ */ x.jsx("div", {
					className: "dialog-actions",
					children: /* @__PURE__ */ x.jsxs("a", {
						className: "button button-secondary",
						href: c(e, {
							namespace: O.namespace,
							app_id: O.app_id,
							driver_pod: O.driver_pod,
							driver_uid: O.uid
						}),
						children: ["Check live driver ", /* @__PURE__ */ x.jsx(j, { name: "arrow" })]
					})
				})
			]
		})
	] }) : /* @__PURE__ */ x.jsxs("div", {
		className: "empty-state",
		role: "status",
		children: [/* @__PURE__ */ x.jsx("h1", { children: "Run history is not available" }), /* @__PURE__ */ x.jsx("p", { children: "Ask the service administrator to enable the metadata recorder." })]
	});
}
function cr({ config: e, transport: t, Submit: n, RunView: i, ConnectServers: o, Resources: s, namespaceEditable: c = e.namespaceEditable ?? !0 }) {
	let l = r.useMemo(() => t ?? m({ basePath: e.basePath }), [t, e.basePath]), [u, d] = r.useState({
		view: e.view,
		namespace: e.namespace,
		appId: e.appId,
		driverUid: e.driverUid
	});
	r.useEffect(() => {
		d({
			view: e.view,
			namespace: e.namespace,
			appId: e.appId,
			driverUid: e.driverUid
		});
	}, [
		e.view,
		e.namespace,
		e.appId,
		e.driverUid
	]);
	let f = r.useRef(null), p = r.useRef(!1), h = r.useRef(void 0), [g, _] = r.useState();
	r.useEffect(() => {
		p.current && (p.current = !1, f.current?.querySelector("h1")?.focus());
	}, [u.view]);
	let v = {
		...e,
		...u
	};
	function y(t) {
		if (d((e) => ({
			...e,
			namespace: t
		})), !e.embedded) {
			let e = new URL(window.location.href);
			e.searchParams.set("namespace", t), window.history.replaceState(window.history.state, "", e);
		}
	}
	return /* @__PURE__ */ x.jsxs("div", {
		className: `spark-console ${e.embedded ? "console-embedded" : "console-standalone"}`,
		children: [!e.embedded && /* @__PURE__ */ x.jsxs("aside", {
			className: "console-sidebar",
			"aria-label": "Console navigation",
			children: [
				/* @__PURE__ */ x.jsxs("a", {
					className: "brand",
					href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(u.namespace)}`),
					children: [/* @__PURE__ */ x.jsx(re, {}), /* @__PURE__ */ x.jsxs("span", { children: ["spark", /* @__PURE__ */ x.jsx("span", {
						className: "brand-subtitle",
						children: "ON KUBERNETES"
					})] })]
				}),
				/* @__PURE__ */ x.jsx("div", {
					className: "sidebar-section-label",
					children: "WORKSPACE"
				}),
				/* @__PURE__ */ x.jsxs("nav", { children: [
					/* @__PURE__ */ x.jsxs("a", {
						className: `sidebar-link ${["apps", "run"].includes(u.view) ? "sidebar-link-active" : ""}`,
						"aria-current": ["apps", "run"].includes(u.view) ? "page" : void 0,
						href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(u.namespace)}`),
						children: [/* @__PURE__ */ x.jsx(j, { name: "grid" }), "Applications"]
					}),
					e.runsEnabled && /* @__PURE__ */ x.jsxs("a", {
						className: `sidebar-link ${u.view === "runs" ? "sidebar-link-active" : ""}`,
						"aria-current": u.view === "runs" ? "page" : void 0,
						href: a(e.basePath, `/webserver/runs?namespace=${encodeURIComponent(u.namespace)}`),
						children: [/* @__PURE__ */ x.jsx(j, { name: "layers" }), "Recorded runs"]
					}),
					[[
						"submit",
						"Submit job",
						"play",
						e.submissionEnabled && n
					], [
						"connect",
						"Spark Connect",
						"terminal",
						e.connectEnabled && o
					]].map(([t, n, r, i]) => i && /* @__PURE__ */ x.jsxs("a", {
						className: `sidebar-link ${u.view === t ? "sidebar-link-active" : ""}`,
						"aria-current": u.view === t ? "page" : void 0,
						href: a(e.basePath, `/webserver/${t}?namespace=${encodeURIComponent(u.namespace)}`),
						children: [/* @__PURE__ */ x.jsx(j, { name: r }), n]
					}, t)),
					u.view === "logs" && /* @__PURE__ */ x.jsxs("span", {
						className: "sidebar-link sidebar-link-active",
						"aria-current": "page",
						children: [/* @__PURE__ */ x.jsx(j, { name: "terminal" }), "Driver logs"]
					})
				] }),
				/* @__PURE__ */ x.jsxs("div", {
					className: "sidebar-footer",
					children: [/* @__PURE__ */ x.jsxs("span", {
						className: "sidebar-status",
						children: [/* @__PURE__ */ x.jsx(j, { name: "layers" }), "Kubernetes console"]
					}), /* @__PURE__ */ x.jsxs("span", {
						className: "sidebar-version",
						children: ["v", e.version]
					})]
				})
			]
		}), /* @__PURE__ */ x.jsxs("main", {
			className: "console-main",
			children: [/* @__PURE__ */ x.jsx("div", {
				className: "console-content",
				ref: f,
				children: !e.embedded && u.view === "run" && i ? /* @__PURE__ */ x.jsx(i, {
					config: v,
					transport: l
				}, JSON.stringify(e.run)) : !e.embedded && u.view === "submit" && e.submissionEnabled && n ? /* @__PURE__ */ x.jsx(n, { config: v }) : !e.embedded && u.view === "connect" && e.connectEnabled && o ? /* @__PURE__ */ x.jsx(o, {
					config: v,
					onNamespaceChange: y
				}) : u.view === "runs" ? /* @__PURE__ */ x.jsx(sr, {
					config: v,
					transport: l,
					namespaceEditable: c,
					onNamespaceChange: y
				}) : u.view === "logs" ? /* @__PURE__ */ x.jsx(tr, {
					config: v,
					transport: l,
					onBack: function() {
						p.current = !0, _(h.current), d({
							view: "apps",
							namespace: u.namespace,
							appId: void 0,
							driverUid: void 0
						});
					}
				}) : /* @__PURE__ */ x.jsx(be, {
					Resources: s,
					restoreLogsFor: g,
					onFocusRestored: () => _(void 0),
					config: v,
					transport: l,
					namespaceEditable: c,
					onOpenLogs: function(t) {
						p.current = !0, h.current = t.app_id, d({
							view: "logs",
							namespace: t.namespace || e.namespace,
							appId: t.app_id,
							driverUid: t.driver_uid ?? void 0
						});
					},
					onNamespaceChange: y
				})
			}), /* @__PURE__ */ x.jsxs("footer", {
				className: "console-footer",
				children: [/* @__PURE__ */ x.jsx("span", { children: "Spark on Kubernetes" }), /* @__PURE__ */ x.jsxs("a", {
					href: "https://hussein.awala.fr/spark-on-k8s/",
					target: "_blank",
					rel: "noopener noreferrer",
					children: ["Documentation", /* @__PURE__ */ x.jsx(j, { name: "external" })]
				})]
			})]
		})]
	});
}
// src/standalone.tsx
var lr = document.getElementById("spark-console-root"), ur = document.getElementById("spark-console-config");
if (lr && ur) {
	let e = JSON.parse(ur.textContent || "{}");
	Sn.createRoot(lr).render(/* @__PURE__ */ x.jsx(
		// src/SparkConsole.tsx
		function(e) {
			try {
				a(e.config.basePath, "/");
			} catch {
				return /* @__PURE__ */ x.jsx("div", {
					className: "spark-console console-embedded",
					children: /* @__PURE__ */ x.jsx("div", {
						className: "console-content",
						children: /* @__PURE__ */ x.jsx("p", {
							role: "alert",
							children: "The console base path is invalid. Check the deployment configuration."
						})
					})
				});
			}
			return /* @__PURE__ */ x.jsx(cr, { ...e });
		},
		{
			RunView: function({ config: e, transport: t }) {
				return !e.run || e.run.namespace !== e.namespace || e.embedded ? /* @__PURE__ */ x.jsx("p", {
					role: "alert",
					children: "This run link is incomplete."
				}) : /* @__PURE__ */ x.jsx(st, {
					config: e,
					run: e.run,
					transport: t
				}, c(e, e.run));
			},
			ConnectServers: function(e) {
				let { config: t } = e;
				return !t.connectEnabled || t.embedded ? /* @__PURE__ */ x.jsx("p", {
					role: "status",
					children: "Spark Connect is unavailable."
				}) : /* @__PURE__ */ x.jsx(mn, { ...e }, JSON.stringify([t.basePath, t.namespace]));
			},
			Submit: function({ config: e }) {
				return e.embedded || !e.submissionEnabled ? null : /* @__PURE__ */ x.jsx(an, { config: e }, JSON.stringify([
					e.basePath,
					e.namespace,
					e.namespaceEditable,
					e.namespaces
				]));
			},
			Resources: it,
			config: e
		}
	));
}
