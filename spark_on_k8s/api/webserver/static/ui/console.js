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
	var re = typeof reportError == "function" ? reportError : function(e) {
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
	function ie(e) {
		var t = w.T, n = {};
		n.types = t === null ? null : t.types, w.T = n;
		try {
			var r = e(), i = w.S;
			i !== null && i(n, r), typeof r == "object" && r && typeof r.then == "function" && r.then(C, re);
		} catch (e) {
			re(e);
		} finally {
			t !== null && n.types !== null && (t.types = n.types), w.T = t;
		}
	}
	function ae(e) {
		var t = w.T;
		if (t !== null) {
			var n = t.types;
			n === null ? t.types = [e] : n.indexOf(e) === -1 && n.push(e);
		} else ie(ae.bind(null, e));
	}
	var oe = {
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
	e.Activity = f, e.Children = oe, e.Component = v, e.Fragment = r, e.Profiler = a, e.PureComponent = b, e.StrictMode = i, e.Suspense = l, e.ViewTransition = p, e.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE = w, e.__COMPILER_RUNTIME = {
		__proto__: null,
		c: function(e) {
			return w.H.useMemoCache(e);
		}
	}, e.addTransitionType = ae, e.cache = function(e) {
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
	}, e.startTransition = ie, e.unstable_useCacheRefresh = function() {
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
	let { namespace: n, app_id: r, driver_pod: i, driver_uid: o } = t, s = new URLSearchParams({
		namespace: n,
		app_id: r,
		driver_pod: i,
		driver_uid: o
	});
	return a(e.basePath, `/webserver/run?${s}`);
}
function s(e) {
	return e == null ? {} : { "X-Spark-Driver-Uid": e };
}
function c(e) {
	return e instanceof Error ? e.message : "Something went wrong. Please try again.";
}
var l = class extends Error {
	status;
	constructor(e, t) {
		super(e), this.status = t;
	}
};
async function u(e) {
	if (e.ok) return e;
	let t = `The request failed (${e.status}). Please try again.`, n = await e.text();
	try {
		let e = JSON.parse(n);
		t = (typeof e.detail == "string" ? e.detail : e.detail?.message) || e.message || e.error?.message || t;
	} catch {
		n && !n.trimStart().startsWith("<") && (t = n.slice(0, 500));
	}
	throw new l(t, e.status);
}
function d(e) {
	let t = (t) => a(e.basePath, t);
	return {
		async runsConfig(e) {
			return (await u(await fetch(t("/runs/v1/config"), {
				signal: e,
				credentials: "same-origin"
			}))).json();
		},
		async listRuns({ namespace: e, status: n, presence: r, q: i, from: a, to: o, limit: s, cursor: c, signal: l }) {
			let d = new URLSearchParams({
				namespace: e,
				limit: String(s)
			});
			return n && d.set("status", n), r && d.set("presence", r), i && d.set("q", i), a && d.set("from", a), o && d.set("to", o), c && d.set("cursor", c), (await u(await fetch(t(`/runs/v1?${d}`), {
				signal: l,
				credentials: "same-origin"
			}))).json();
		},
		async diagnoseApp(e, n) {
			return f(await u(await fetch(t(`/webserver/api/apps/${encodeURIComponent(e.namespace ?? "")}/pods/${encodeURIComponent(e.driver_pod ?? "")}/diagnostics`), {
				signal: n,
				credentials: "same-origin"
			})), e);
		},
		async listApps({ namespace: e, limit: n, cursor: r, signal: i }) {
			let a = new URLSearchParams({
				namespace: e,
				limit: String(n)
			});
			return r && a.set("continue_from", r), (await u(await fetch(t(`/webserver/api/apps?${a}`), {
				signal: i,
				credentials: "same-origin"
			}))).json();
		},
		async listHistory({ signal: e }) {
			return (await (await u(await fetch(t("/webserver/api/history"), {
				signal: e,
				credentials: "same-origin"
			}))).json()).items;
		},
		async killApp(e, n, r) {
			await u(await fetch(t(`/app/${encodeURIComponent(e)}/${encodeURIComponent(n)}`), {
				method: "PATCH",
				headers: s(r),
				credentials: "same-origin"
			}));
		},
		async deleteApp(e, n, r) {
			await u(await fetch(t(`/app/${encodeURIComponent(e)}/${encodeURIComponent(n)}`), {
				method: "DELETE",
				headers: s(r),
				credentials: "same-origin"
			}));
		},
		openLogs(e, n, r) {
			let i = new URL(t(`/webserver/ws/logs/${encodeURIComponent(e)}/${encodeURIComponent(n)}?tail=${r}`), window.location.origin);
			return i.protocol = i.protocol === "https:" ? "wss:" : "ws:", new WebSocket(i);
		}
	};
}
async function f(e, t) {
	let { application: n, diagnosis: r } = await e.json(), i = !t.driver_logs && t.app_id === t.driver_pod;
	if (n?.source !== "kubernetes" || t.driver_uid && n.driver_uid !== t.driver_uid || n.created_at !== t.created_at || n.app_id !== t.app_id || n.driver_logs !== t.driver_logs || n.namespace !== t.namespace || n.driver_pod !== t.driver_pod || !r?.app_id || !i && r.app_id !== t.app_id || r.namespace !== t.namespace || r.driver_pod !== t.driver_pod) throw Error("Diagnostics belong to a different driver. Refresh the application snapshot and try again.");
	return r;
}
function p(e, t) {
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
function m(e) {
	return !e.sharedId && e.source === "kubernetes" && e.driver_logs && !!e.namespace;
}
// src/useApplicationWatch.ts
function h(e, t) {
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
function g({ config: e, snapshot: t, enabled: n, paused: i, reload: o, invalidate: s, publish: c }) {
	let { basePath: l, namespace: u } = e, d = r.useRef(!1), f = r.useRef(0), p = r.useRef(null), [m, g] = r.useState(!document.hidden), [_, v] = r.useState(null), y = e.watchEnabled && !e.embedded && n;
	r.useEffect(() => {
		if (!y) return;
		let e = () => g(!document.hidden);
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
		_ && !i && m && (v(null), _.aborted || o());
	}, [
		_,
		i,
		m,
		o
	]), r.useEffect(() => {
		if (!y || !t || t.signal.aborted || !window.EventSource || Date.now() < f.current) return;
		let { signal: e, items: n, version: r } = t;
		function i() {
			b.current.invalidate(), v(e);
		}
		if (!m || p.current === e) {
			i();
			return;
		}
		let o = h(n, u);
		if (!o) return;
		p.current = e;
		let s = new URLSearchParams({
			namespace: u,
			resource_version: r
		}), c = Date.now(), g;
		try {
			g = new EventSource(a(l, `/webserver/api/apps/watch?${s}`));
		} catch {
			f.current = Date.now() + 6e4;
			return;
		}
		d.current = !0;
		let _ = !1, x;
		function S() {
			_ = !0, d.current = !1, g.close(), window.clearTimeout(x), window.clearTimeout(w);
		}
		function C(t) {
			_ || e.aborted || (S(), (t || Date.now() - c < 5e3) && (f.current = Date.now() + 6e4), i());
		}
		let w = window.setTimeout(() => C(!0), 7e4);
		g.onerror = () => C(!0), g.addEventListener("fallback", () => C(!0)), g.addEventListener("reset", () => C(!1));
		function T() {
			return _ || e.aborted ? !0 : b.current.paused ? (S(), i(), !0) : !1;
		}
		return g.onmessage = ({ data: e }) => {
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
var _ = /* @__PURE__ */ e(((e) => {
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
})), v = (/* @__PURE__ */ e(((e, t) => {
	t.exports = _();
})))(), y = /* @__PURE__ */ new Set(), b, x = Date.now();
function S() {
	x = Date.now();
	for (let e of y) e();
}
function C() {
	window.clearInterval(b), document.hidden || (S(), b = window.setInterval(S, 1e3));
}
function w(e) {
	return y.add(e), y.size === 1 && (document.addEventListener("visibilitychange", C), C()), () => {
		y.delete(e), y.size || (window.clearInterval(b), document.removeEventListener("visibilitychange", C));
	};
}
function T() {
	return r.useSyncExternalStore(w, () => x);
}
function E(e, t) {
	let n = Math.floor((t - e) / 1e3);
	if (!Number.isFinite(n) || n < 0) return "—";
	let r = Math.floor(n / 3600), i = Math.floor(n / 60) % 60, a = n % 60;
	return `${r ? r + "h " : ""}${r || i ? i + "m " : ""}${a}s`;
}
function ee({ start: e }) {
	return /* @__PURE__ */ v.jsx(v.Fragment, { children: E(e, T()) });
}
function D({ app: e }) {
	let t = Date.parse(e.started_at ?? "");
	return Number.isFinite(t) ? e.finished_at ? /* @__PURE__ */ v.jsx(v.Fragment, { children: E(t, Date.parse(e.finished_at)) }) : e.status === "Running" ? /* @__PURE__ */ v.jsx(ee, { start: t }) : /* @__PURE__ */ v.jsx(v.Fragment, { children: "—" }) : /* @__PURE__ */ v.jsx(v.Fragment, { children: "—" });
}
// src/SnapshotAge.tsx
function te({ fetchedAt: e, label: t }) {
	let n = T();
	if (!e) return /* @__PURE__ */ v.jsxs("span", { children: [t, ": no successful fetch yet."] });
	let r = Math.max(0, Math.floor((n - e.getTime()) / 1e3));
	return /* @__PURE__ */ v.jsxs("span", { children: [
		t,
		" fetched",
		" ",
		/* @__PURE__ */ v.jsxs("time", {
			dateTime: e.toISOString(),
			title: e.toLocaleString(),
			"aria-label": `${e.toLocaleString()} (${r}s ago)`,
			children: [r, "s ago"]
		}),
		"."
	] });
}
// src/icons.tsx
var O = {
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
function k({ name: e, className: t, style: n }) {
	return /* @__PURE__ */ v.jsx("svg", {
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
		children: /* @__PURE__ */ v.jsx("path", { d: O[e] })
	});
}
function A() {
	return /* @__PURE__ */ v.jsx("svg", {
		"aria-hidden": "true",
		width: "30",
		height: "32",
		viewBox: "0 0 30 32",
		fill: "none",
		children: /* @__PURE__ */ v.jsx("path", {
			d: "m17 1-3 11H3l9 7-4 12 19-17H16l5-13h-4Z",
			fill: "currentColor"
		})
	});
}
// src/Dialog.tsx
function ne({ title: e, onClose: t, children: n, className: i = "" }) {
	let a = r.useRef(null), o = r.useId();
	return r.useEffect(() => {
		let e = a.current, t = document.activeElement;
		return e?.showModal(), () => {
			e?.close(), t instanceof HTMLElement && t.isConnected && t.focus();
		};
	}, []), /* @__PURE__ */ v.jsxs("dialog", {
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
		children: [/* @__PURE__ */ v.jsxs("div", {
			className: "dialog-heading",
			children: [/* @__PURE__ */ v.jsx("h2", {
				id: o,
				children: e
			}), /* @__PURE__ */ v.jsx("button", {
				className: "icon-button",
				type: "button",
				"aria-label": "Close dialog",
				onClick: t,
				children: /* @__PURE__ */ v.jsx(k, { name: "close" })
			})]
		}), n]
	});
}
// src/LogExcerpt.tsx
var re = 1e3, ie = 1e5;
function ae(e, t) {
	let n = URL.createObjectURL(new Blob([e], { type: "text/plain;charset=utf-8" })), r = document.createElement("a");
	r.href = n, r.download = t, r.click(), setTimeout(() => URL.revokeObjectURL(n), 0);
}
function oe({ text: e, onClose: t }) {
	let n = e.split("\n").slice(0, re).join("\n").slice(0, ie), [i, a] = r.useState(n), [o, s] = r.useState(""), [c, l] = r.useState("");
	function u(e) {
		a(e.split("\n").slice(0, re).join("\n").slice(0, ie)), l("");
	}
	async function d() {
		try {
			await navigator.clipboard.writeText(i), l("Prepared excerpt copied.");
		} catch {
			l("Copy unavailable. Download the prepared excerpt instead.");
		}
	}
	return /* @__PURE__ */ v.jsxs(ne, {
		title: "Prepare log excerpt",
		onClose: t,
		children: [
			/* @__PURE__ */ v.jsx("p", { children: "This frozen preview starts with the visible lines, including your search. Edit it to remove lines before sharing. Processing stays in this browser." }),
			/* @__PURE__ */ v.jsxs("p", {
				className: "muted",
				children: [
					"Limited to the first 1,000 lines and 100,000 characters.",
					n !== e && " The visible selection was truncated.",
					" Masking is assistance only; review the entire preview for sensitive information."
				]
			}),
			/* @__PURE__ */ v.jsxs("label", {
				className: "excerpt-label",
				children: ["Excerpt preview", /* @__PURE__ */ v.jsx("textarea", {
					"aria-label": "Excerpt preview",
					rows: 12,
					maxLength: ie,
					value: i,
					onChange: (e) => u(e.target.value)
				})]
			}),
			/* @__PURE__ */ v.jsxs("label", {
				className: "excerpt-label",
				children: ["Exact value to mask", /* @__PURE__ */ v.jsx("input", {
					value: o,
					onChange: (e) => s(e.target.value),
					autoComplete: "off"
				})]
			}),
			/* @__PURE__ */ v.jsxs("div", {
				className: "dialog-actions",
				children: [/* @__PURE__ */ v.jsx("button", {
					className: "button button-secondary",
					disabled: !o,
					onClick: () => {
						u(i.split(o).join("[MASKED]")), s("");
					},
					children: "Mask exact value"
				}), /* @__PURE__ */ v.jsx("button", {
					className: "button button-secondary",
					onClick: () => u(i.replace(/(\b(?:password|token|secret|api[_-]?key)\s*[=:]\s*)([^\s,;]+)/gi, "$1[MASKED]").replace(/(\bBearer\s+)[A-Za-z0-9._~+\/-]+/gi, "$1[MASKED]")),
					children: "Mask common credentials"
				})]
			}),
			c && /* @__PURE__ */ v.jsx("p", {
				role: "status",
				children: c
			}),
			/* @__PURE__ */ v.jsxs("div", {
				className: "dialog-actions",
				children: [/* @__PURE__ */ v.jsx("button", {
					className: "button button-secondary",
					disabled: !i,
					onClick: () => void d(),
					children: "Copy prepared excerpt"
				}), /* @__PURE__ */ v.jsx("button", {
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
function de({ app: e, transport: t }) {
	let [n, i] = r.useState(null), [a, o] = r.useState(null), [s, l] = r.useState(null), [u, d] = r.useState(0), [f, p] = r.useState(null), [m, h] = r.useState(!1), g = r.useRef(""), _ = e.source === "kubernetes" && !!e.driver_pod && !!e.namespace && !!t.diagnoseApp;
	return r.useLayoutEffect(() => {
		let n = new AbortController();
		o(null);
		let r = `${e.namespace}/${e.app_id}/${e.driver_pod}/${e.driver_uid}/${e.created_at}/${e.driver_logs}/${e.source}`;
		return g.current !== r && (i(null), p(null), g.current = r), l(null), h(_), _ && t.diagnoseApp(e, n.signal).then((e) => {
			n.signal.aborted || (i(e), p(/* @__PURE__ */ new Date()), h(!1));
		}, (e) => {
			n.signal.aborted || (l(c(e)), h(!1));
		}), () => n.abort();
	}, [
		e.app_id,
		e.created_at,
		e.driver_logs,
		e.driver_pod,
		e.driver_uid,
		e.namespace,
		e.source,
		_,
		t,
		u
	]), _ ? /* @__PURE__ */ v.jsxs("section", {
		className: "diagnostics",
		"aria-label": "Application diagnostics",
		children: [
			/* @__PURE__ */ v.jsx("h3", { children: "Diagnostics" }),
			/* @__PURE__ */ v.jsx("p", {
				className: "muted",
				children: /* @__PURE__ */ v.jsx(te, {
					fetchedAt: f,
					label: "Diagnostic snapshot"
				})
			}),
			n && /* @__PURE__ */ v.jsxs("div", {
				className: "app-links",
				children: [/* @__PURE__ */ v.jsx("button", {
					className: "button button-secondary",
					"aria-disabled": m,
					onClick: () => {
						m || d((e) => e + 1);
					},
					children: "Refresh diagnostics"
				}), /* @__PURE__ */ v.jsx("button", {
					className: "button button-secondary",
					disabled: m,
					"aria-expanded": a !== null,
					onClick: () => o(a ? null : ue(n)),
					children: a ? "Hide preview" : "Preview redacted report"
				})]
			}),
			!n && !s && /* @__PURE__ */ v.jsx("p", {
				role: "status",
				children: "Checking pod states and events…"
			}),
			s && /* @__PURE__ */ v.jsxs("div", {
				className: "notice notice-error",
				role: "alert",
				children: [
					/* @__PURE__ */ v.jsx("p", { children: s }),
					n && /* @__PURE__ */ v.jsx("p", { children: "Previous diagnostic snapshot is still shown." }),
					/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						onClick: () => d((e) => e + 1),
						children: "Retry diagnostics"
					})
				]
			}),
			n && /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
				/* @__PURE__ */ v.jsxs("p", {
					className: "muted",
					children: [
						n.inspected_pods,
						" pods · ",
						n.inspected_events,
						" events inspected"
					]
				}),
				n.incomplete && /* @__PURE__ */ v.jsx("p", {
					className: "notice",
					role: "status",
					children: "Some evidence was unavailable or exceeded collection limits."
				}),
				a && /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
					/* @__PURE__ */ v.jsxs("label", {
						className: "excerpt-label",
						children: ["Redacted diagnostic JSON", /* @__PURE__ */ v.jsx("textarea", {
							rows: 10,
							value: a,
							readOnly: !0
						})]
					}),
					/* @__PURE__ */ v.jsx("p", {
						className: "muted",
						children: "Review before sharing. This file includes only counts, collection completeness, finding codes and severities. Names, identifiers and event text stay out of the file."
					}),
					/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						onClick: () => ae(a, "spark-diagnostics-redacted.json"),
						children: "Download redacted report"
					})
				] }),
				n.findings.length === 0 && /* @__PURE__ */ v.jsx("p", { children: "No specific problems observed in this snapshot." }),
				n.findings.map((e, t) => /* @__PURE__ */ v.jsxs("article", {
					className: "diagnostic-finding",
					children: [
						/* @__PURE__ */ v.jsx("h4", { children: e.summary }),
						/* @__PURE__ */ v.jsxs("p", {
							className: "muted",
							children: [
								e.severity,
								" · ",
								e.resource,
								e.container && ` / ${e.container}`
							]
						}),
						/* @__PURE__ */ v.jsx("p", { children: e.evidence }),
						/* @__PURE__ */ v.jsxs("p", { children: [
							/* @__PURE__ */ v.jsx("strong", { children: "Next step:" }),
							" ",
							e.remediation
						] })
					]
				}, `${e.code}-${e.resource}-${e.container ?? ""}-${t}`))
			] })
		]
	}) : null;
}
// src/Applications.tsx
var fe = 50, pe = [
	"Running",
	"Pending",
	"Succeeded",
	"Failed",
	"Unknown"
], me = ["Succeeded", "Failed"], he = new Intl.Collator(void 0, {
	numeric: !0,
	sensitivity: "base"
});
function ge(e, t) {
	if (t === "default") return e;
	if (t === "name-asc" || t === "name-desc") {
		let n = t === "name-asc" ? 1 : -1;
		return [...e].sort((e, t) => !e.name || !t.name ? Number(!e.name) - Number(!t.name) : n * he.compare(e.name, t.name));
	}
	let n = t === "newest" ? -1 : 1;
	return e.map((e) => ({
		app: e,
		time: Date.parse(e.created_at ?? "")
	})).sort((e, t) => Number.isNaN(e.time) || Number.isNaN(t.time) ? Number(Number.isNaN(e.time)) - Number(Number.isNaN(t.time)) : n * (e.time - t.time)).map(({ app: e }) => e);
}
function j({ status: e }) {
	let t = pe.includes(e) ? e.toLowerCase() : "unknown";
	return /* @__PURE__ */ v.jsxs("span", {
		className: `status-badge status-${t}`,
		children: [/* @__PURE__ */ v.jsx("span", { className: "status-dot" }), e || "Unknown"]
	});
}
function M(e) {
	if (!e) return "—";
	let t = new Date(e);
	return Number.isNaN(t.getTime()) ? "—" : t.toLocaleString(void 0, {
		month: "short",
		day: "numeric",
		hour: "2-digit",
		minute: "2-digit"
	});
}
function _e({ app: e, config: t, transport: n, onOpenLogs: r }) {
	if (e.sharedId) return null;
	let i = n.sparkUiUrl ? n.sparkUiUrl(e) : function(e, t) {
		return a(e.basePath, `/webserver/ui/${encodeURIComponent(t.namespace ?? "")}/${encodeURIComponent(t.app_id)}`);
	}(t, e), o = n.historyUrl ? n.historyUrl(e) : function(e, t) {
		return a(e.basePath, `/webserver/ui-history/history/${encodeURIComponent(t.app_id)}`);
	}(t, e), s = `${e.name || e.app_id} (${e.app_id})`;
	return /* @__PURE__ */ v.jsxs("div", {
		className: "app-links",
		children: [
			e.driver_logs && e.namespace && (t.embedded ? /* @__PURE__ */ v.jsxs("button", {
				className: "text-link",
				"aria-label": `Logs for ${s}`,
				"data-app-logs": e.app_id,
				onClick: () => r(e),
				children: [/* @__PURE__ */ v.jsx(k, { name: "logs" }), "Logs"]
			}) : /* @__PURE__ */ v.jsxs("a", {
				className: "text-link",
				"aria-label": `Logs for ${s}`,
				href: function(e, t) {
					return a(e.basePath, `/webserver/logs/${encodeURIComponent(t.namespace ?? "")}/${encodeURIComponent(t.app_id)}?tail=1000`);
				}(t, e),
				children: [/* @__PURE__ */ v.jsx(k, { name: "logs" }), "Logs"]
			})),
			e.spark_ui_proxy && e.namespace && e.status === "Running" && i && /* @__PURE__ */ v.jsxs("a", {
				className: "text-link",
				"aria-label": `Spark UI for ${s}`,
				href: i,
				target: "_blank",
				rel: "noopener noreferrer",
				children: ["Spark UI", /* @__PURE__ */ v.jsx(k, { name: "external" })]
			}),
			e.spark_history_proxy && o && /* @__PURE__ */ v.jsxs("a", {
				className: "text-link",
				"aria-label": `History for ${s}`,
				href: o,
				target: "_blank",
				rel: "noopener noreferrer",
				children: ["History", /* @__PURE__ */ v.jsx(k, { name: "external" })]
			}),
			!e.driver_logs && !e.spark_ui_proxy && !e.spark_history_proxy && /* @__PURE__ */ v.jsx("span", {
				className: "muted",
				children: "No links available"
			})
		]
	});
}
function ve({ Resources: e, restoreLogsFor: t, onFocusRestored: n, config: i, transport: a, namespaceEditable: s, onOpenLogs: u, onNamespaceChange: d }) {
	let f = r.useRef(null), h = i.namespace, [_, y] = r.useState(i.namespace), [b, x] = r.useState([]), [S, C] = r.useState([]), [w, T] = r.useState(null), [E, ee] = r.useState(!0), [O, A] = r.useState(!1), [re, ie] = r.useState(null), [ae, oe] = r.useState(!1), [se, ce] = r.useState(!1), [le, ue] = r.useState(i.historyEnabled), [he, ve] = r.useState(null), be = he?.cursor ? null : he?.message, [xe, N] = r.useState(null), [Se, Ce] = r.useState(""), [we, Te] = r.useState("all"), [Ee, et] = r.useState("default"), [tt, nt] = r.useState(Math.max(0, i.refreshInterval)), [rt, it] = r.useState(null), [at, ot] = r.useState(null), [st, ct] = r.useState(null), [P, lt] = r.useState(null), [F, ut] = r.useState(!1), [dt, ft] = r.useState(null), [pt, mt] = r.useState(null), ht = r.useRef(null), gt = r.useRef(null), _t = r.useRef(0), vt = r.useRef(!1), yt = r.useRef(!1), bt = r.useCallback(async (e) => {
		let t = !!e;
		ht.current?.abort(), ie(null);
		let n = new AbortController();
		ht.current = n, vt.current = !0, t || oe(!1), t ? ce(!0) : A(!0), ve(null);
		try {
			let r = [], i = e, o = t ? fe : Math.max(fe, _t.current), s = /* @__PURE__ */ new Set(), c = null, l = null;
			do {
				let e = await a.listApps({
					namespace: h,
					limit: fe,
					cursor: i,
					signal: n.signal
				});
				if (i ? l !== e.resource_version && (l = null) : l = e.resource_version ?? null, r.push(...e.items), c = e.next_cursor, t || !c || r.length >= o) break;
				if (s.has(c)) throw Error("The server returned a repeated page. Please refresh and try again.");
				s.add(c), i = c;
			} while (!n.signal.aborted);
			if (n.signal.aborted) return;
			t || oe(!0), !t && !c && l && ie({
				items: r,
				version: l,
				signal: n.signal
			}), x((e) => {
				let n = t ? [...e, ...r] : r;
				return _t.current = n.length, n;
			}), T(c), it(/* @__PURE__ */ new Date());
		} catch (t) {
			if (!n.signal.aborted) {
				let n = t instanceof l && [400, 410].includes(t.status);
				n && T(null), ve({
					message: c(t),
					cursor: n ? void 0 : e
				});
			}
		} finally {
			ht.current === n && !n.signal.aborted && (vt.current = !1, ee(!1), A(!1), ce(!1));
		}
	}, [h, a]), xt = r.useCallback(async () => {
		if (gt.current?.abort(), !i.historyEnabled) {
			C([]), ue(!1);
			return;
		}
		let e = new AbortController();
		gt.current = e, yt.current = !0, ue(!0), N(null);
		try {
			let t = await a.listHistory({ signal: e.signal });
			e.signal.aborted || (C(t), ot(/* @__PURE__ */ new Date()));
		} catch (t) {
			e.signal.aborted || N(c(t));
		} finally {
			gt.current === e && (yt.current = !1), e.signal.aborted || ue(!1);
		}
	}, [i.historyEnabled, a]);
	r.useEffect(() => {
		y(i.namespace);
	}, [i.namespace]), r.useEffect(() => (_t.current = 0, x([]), T(null), ct(null), it(null), ee(!0), bt(), () => ht.current?.abort()), [bt]), r.useEffect(() => (xt(), () => gt.current?.abort()), [xt]);
	let St = !!i.stopRefreshWhenFinished && b.length > 0 && b.every((e) => me.includes(e.status)), Ct = g({
		config: i,
		snapshot: re,
		enabled: tt > 0 && !St,
		paused: !!(st || P),
		reload: bt,
		invalidate() {
			ie(null), oe(!1), (st || P) && ve({ message: "The live snapshot is out of date." });
		},
		publish(e) {
			_t.current = e.length, x(e), it(/* @__PURE__ */ new Date());
		}
	});
	r.useEffect(() => {
		if (!tt || st || P || St) return;
		let e = window.setInterval(() => {
			!document.hidden && !vt.current && (Ct.current || bt(), yt.current || xt());
		}, tt * 1e3);
		return () => window.clearInterval(e);
	}, [
		tt,
		bt,
		xt,
		st,
		P,
		St,
		Ct
	]), r.useEffect(() => {
		if (!t || E) return;
		let e = Array.from(f.current?.querySelectorAll("[data-app-logs]") ?? []).find((e) => e.dataset.appLogs === t);
		e ? e.focus() : (f.current?.querySelector("h1")?.focus(), mt("The previous application's Logs control is unavailable. Applications are shown.")), n?.();
	}, [
		t,
		E,
		n
	]);
	let wt = r.useMemo(() => p(b, S), [b, S]), Tt = r.useMemo(() => ge(wt, Ee), [wt, Ee]), Et = r.useMemo(() => {
		let e = Se.trim().toLowerCase();
		return Tt.filter((t) => (we === "all" || t.status === we) && (!e || [
			t.app_id,
			t.name,
			t.driver_pod,
			t.image
		].some((t) => t?.toLowerCase().includes(e))));
	}, [
		Tt,
		Se,
		we
	]), I = wt.find((e) => e.rowKey === st);
	r.useEffect(() => {
		I || !st || E || O || le || (ct(null), f.current?.querySelector("h1")?.focus(), mt("The selected application is no longer listed. Its details were closed."));
	}, [
		st,
		I,
		E,
		O,
		le
	]);
	let en = r.useMemo(() => {
		let e = /* @__PURE__ */ new Map();
		for (let { status: t } of wt) e.set(t, (e.get(t) ?? 0) + 1);
		return e;
	}, [wt]), tn = [.../* @__PURE__ */ new Set([
		0,
		5,
		10,
		30,
		60,
		tt
	])].sort((e, t) => e - t), nn = P && I && m(I) && I.app_id === P.app.app_id && I.namespace === P.app.namespace && I.namespace === h && I.driver_uid === P.app.driver_uid && I.driver_pod === P.app.driver_pod && I.created_at === P.app.created_at && (P.action === "kill" ? i.allowKill && I.status === "Running" : i.allowDelete), rn = nn && ae && !O && !se;
	async function an() {
		if (P?.app.namespace && rn && !F) {
			ut(!0), ft(null);
			try {
				let { app: e, action: t } = P;
				t === "kill" ? await a.killApp(e.namespace, e.app_id, e.driver_uid) : await a.deleteApp(e.namespace, e.app_id, e.driver_uid), mt(t === "kill" ? `Stop requested for ${e.name || e.app_id}.` : `Deletion requested for ${e.name || e.app_id}.`), lt(null), t === "delete" && ct(null), bt();
			} catch (e) {
				e instanceof l && [404, 409].includes(e.status) ? (oe(!1), ve({ message: c(e) })) : ft(c(e));
			} finally {
				ut(!1);
			}
		}
	}
	function on(e, t) {
		ft(null), lt({
			app: e,
			action: t,
			fetchedAt: e.source === "history" ? at : rt
		});
	}
	return /* @__PURE__ */ v.jsxs("div", {
		ref: f,
		children: [
			/* @__PURE__ */ v.jsxs("header", {
				className: "page-heading",
				children: [/* @__PURE__ */ v.jsxs("div", { children: [
					/* @__PURE__ */ v.jsx("div", {
						className: "eyebrow",
						children: i.contextLabel || "SPARK ON KUBERNETES"
					}),
					/* @__PURE__ */ v.jsxs("h1", {
						tabIndex: -1,
						children: ["Applications", /* @__PURE__ */ v.jsx("span", {
							className: "heading-dot",
							children: "."
						})]
					}),
					/* @__PURE__ */ v.jsx("p", {
						className: "page-description",
						children: "Inspect application status, open Spark UIs, and manage driver logs."
					})
				] }), /* @__PURE__ */ v.jsxs("button", {
					type: "button",
					className: "button button-secondary refresh-button",
					disabled: O || se,
					onClick: () => {
						bt(), xt();
					},
					children: [/* @__PURE__ */ v.jsx(k, {
						name: "refresh",
						className: O ? "spinning" : ""
					}), O && !E ? "Refreshing…" : "Refresh"]
				})]
			}),
			/* @__PURE__ */ v.jsxs("div", {
				className: "scope-bar",
				children: [s && i.namespaces?.length ? /* @__PURE__ */ v.jsxs("div", {
					className: "namespace-form",
					children: [/* @__PURE__ */ v.jsxs("label", {
						htmlFor: "console-namespace",
						children: [/* @__PURE__ */ v.jsx(k, { name: "layers" }), "Namespace"]
					}), /* @__PURE__ */ v.jsx("select", {
						id: "console-namespace",
						value: h,
						onChange: (e) => d(e.target.value),
						children: i.namespaces.map((e) => /* @__PURE__ */ v.jsx("option", {
							value: e,
							children: e
						}, e))
					})]
				}) : s ? /* @__PURE__ */ v.jsxs("form", {
					className: "namespace-form",
					onSubmit: (e) => {
						e.preventDefault(), _.trim() && d(_.trim());
					},
					children: [
						/* @__PURE__ */ v.jsxs("label", {
							htmlFor: "console-namespace",
							children: [/* @__PURE__ */ v.jsx(k, { name: "layers" }), "Namespace"]
						}),
						/* @__PURE__ */ v.jsx("input", {
							id: "console-namespace",
							value: _,
							onChange: (e) => y(e.target.value),
							required: !0,
							maxLength: 63,
							pattern: "[a-z0-9](([a-z0-9]|-)*[a-z0-9])?",
							title: "Use lowercase letters, numbers, and hyphens; start and end with a letter or number.",
							autoComplete: "off",
							spellCheck: !1
						}),
						/* @__PURE__ */ v.jsxs("button", {
							className: "button button-small button-secondary",
							type: "submit",
							disabled: !_.trim() || _.trim() === h,
							children: ["Apply", /* @__PURE__ */ v.jsx(k, { name: "arrow" })]
						})
					]
				}) : /* @__PURE__ */ v.jsxs("span", {
					className: "namespace-label",
					children: [
						/* @__PURE__ */ v.jsx(k, { name: "layers" }),
						"Namespace ",
						/* @__PURE__ */ v.jsx("strong", { children: h })
					]
				}), /* @__PURE__ */ v.jsx("div", {
					className: "refresh-settings",
					children: St ? /* @__PURE__ */ v.jsx("span", { children: "Auto-refresh ended" }) : /* @__PURE__ */ v.jsxs(v.Fragment, { children: [/* @__PURE__ */ v.jsx("label", {
						htmlFor: "console-refresh",
						children: "Auto-refresh"
					}), /* @__PURE__ */ v.jsx("select", {
						id: "console-refresh",
						value: tt,
						onChange: (e) => nt(Number(e.target.value)),
						children: tn.map((e) => /* @__PURE__ */ v.jsx("option", {
							value: e,
							children: e ? `Every ${e}s` : "Off"
						}, e))
					})] })
				})]
			}),
			/* @__PURE__ */ v.jsx("section", {
				className: "stats-grid",
				"aria-label": "Loaded application counts",
				children: [
					["all", `Across loaded pages${i.historyEnabled ? " and history" : ""}`],
					["Running", "Currently processing"],
					["Pending", "Waiting to start"],
					["Failed", "May need your attention"]
				].map(([e, t]) => /* @__PURE__ */ v.jsxs("button", {
					className: "stat-card",
					"aria-pressed": we === e,
					title: e === "all" || we === e ? "Show all statuses" : `Filter by status: ${e}`,
					onClick: () => Te(we === e ? "all" : e),
					children: [
						/* @__PURE__ */ v.jsxs("span", {
							className: "stat-label",
							children: [e === "all" ? "Loaded applications" : e, e === "all" ? /* @__PURE__ */ v.jsx(k, { name: "layers" }) : /* @__PURE__ */ v.jsx("span", { className: `stat-marker marker-${e.toLowerCase()}` })]
						}),
						/* @__PURE__ */ v.jsx("strong", { children: E ? "—" : e === "all" ? wt.length : en.get(e) ?? 0 }),
						/* @__PURE__ */ v.jsx("span", {
							className: "stat-note",
							children: t
						})
					]
				}, e))
			}),
			St && /* @__PURE__ */ v.jsxs("div", {
				className: "notice notice-info",
				role: "status",
				children: [/* @__PURE__ */ v.jsx(k, { name: "clock" }), /* @__PURE__ */ v.jsxs("span", { children: [/* @__PURE__ */ v.jsx("strong", { children: "Live refresh ended." }), " The application has finished, so this view no longer updates automatically. Use Refresh to check its latest state."] })]
			}),
			pt && /* @__PURE__ */ v.jsxs("div", {
				className: "notice notice-success",
				role: "status",
				children: [
					/* @__PURE__ */ v.jsx(k, { name: "check" }),
					/* @__PURE__ */ v.jsx("span", { children: pt }),
					/* @__PURE__ */ v.jsx("button", {
						className: "icon-button",
						"aria-label": "Dismiss notification",
						onClick: () => mt(null),
						children: /* @__PURE__ */ v.jsx(k, { name: "close" })
					})
				]
			}),
			he && /* @__PURE__ */ v.jsxs("div", {
				className: "notice notice-error",
				role: "alert",
				children: [
					/* @__PURE__ */ v.jsx(k, { name: "alert" }),
					/* @__PURE__ */ v.jsxs("span", { children: [
						/* @__PURE__ */ v.jsx("strong", { children: he.cursor ? "The next page could not be loaded." : "Applications could not be refreshed." }),
						" ",
						he.message
					] }),
					/* @__PURE__ */ v.jsx("button", {
						className: "text-link",
						onClick: () => void bt(he.cursor),
						children: "Try again"
					})
				]
			}),
			xe && /* @__PURE__ */ v.jsxs("div", {
				className: "notice notice-warning",
				role: "status",
				children: [
					/* @__PURE__ */ v.jsx(k, { name: "alert" }),
					/* @__PURE__ */ v.jsxs("span", { children: [
						/* @__PURE__ */ v.jsx("strong", { children: "History is unavailable." }),
						" Live applications are still shown. ",
						xe
					] }),
					/* @__PURE__ */ v.jsx("button", {
						className: "text-link",
						onClick: () => void xt(),
						children: "Retry history"
					})
				]
			}),
			/* @__PURE__ */ v.jsxs("section", {
				className: "applications-card",
				"aria-label": "Applications",
				children: [
					/* @__PURE__ */ v.jsxs("div", {
						className: "table-toolbar application-controls",
						children: [/* @__PURE__ */ v.jsxs("div", {
							className: "section-title",
							children: [/* @__PURE__ */ v.jsx("h2", { children: "Workloads" }), /* @__PURE__ */ v.jsxs("span", {
								className: "count-pill",
								children: [wt.length, " loaded"]
							})]
						}), /* @__PURE__ */ v.jsxs("div", {
							className: "table-filters",
							children: [
								/* @__PURE__ */ v.jsxs("label", {
									className: "search-field",
									children: [
										/* @__PURE__ */ v.jsx(k, { name: "search" }),
										/* @__PURE__ */ v.jsx("span", {
											className: "sr-only",
											children: "Search loaded applications"
										}),
										/* @__PURE__ */ v.jsx("input", {
											type: "search",
											placeholder: "Search applications…",
											value: Se,
											onChange: (e) => Ce(e.target.value)
										})
									]
								}),
								/* @__PURE__ */ v.jsxs("label", {
									className: "status-select",
									children: [/* @__PURE__ */ v.jsx("span", {
										className: "sr-only",
										children: "Filter by status"
									}), /* @__PURE__ */ v.jsxs("select", {
										value: we,
										onChange: (e) => Te(e.target.value),
										children: [/* @__PURE__ */ v.jsx("option", {
											value: "all",
											children: "All statuses"
										}), pe.map((e) => /* @__PURE__ */ v.jsx("option", {
											value: e,
											children: e
										}, e))]
									})]
								}),
								/* @__PURE__ */ v.jsxs("label", {
									className: "status-select",
									children: [/* @__PURE__ */ v.jsx("span", {
										className: "sr-only",
										children: "Sort loaded applications"
									}), /* @__PURE__ */ v.jsxs("select", {
										value: Ee,
										onChange: (e) => et(e.target.value),
										children: [
											/* @__PURE__ */ v.jsx("option", {
												value: "default",
												children: "Default order"
											}),
											/* @__PURE__ */ v.jsx("option", {
												value: "name-asc",
												children: "Name A–Z"
											}),
											/* @__PURE__ */ v.jsx("option", {
												value: "name-desc",
												children: "Name Z–A"
											}),
											/* @__PURE__ */ v.jsx("option", {
												value: "newest",
												children: "Newest first"
											}),
											/* @__PURE__ */ v.jsx("option", {
												value: "oldest",
												children: "Oldest first"
											})
										]
									})]
								})
							]
						})]
					}),
					E ? /* @__PURE__ */ v.jsxs("div", {
						className: "empty-state",
						role: "status",
						children: [
							/* @__PURE__ */ v.jsx("span", { className: "loading-ring" }),
							/* @__PURE__ */ v.jsx("h3", { children: "Loading applications" }),
							/* @__PURE__ */ v.jsxs("p", { children: [
								"Checking the workloads in ",
								h,
								"."
							] })
						]
					}) : Et.length === 0 ? /* @__PURE__ */ v.jsxs("div", {
						className: "empty-state",
						children: [
							/* @__PURE__ */ v.jsx("div", {
								className: "empty-icon",
								children: /* @__PURE__ */ v.jsx(k, { name: Se || we !== "all" ? "search" : "layers" })
							}),
							/* @__PURE__ */ v.jsx("h3", { children: Se || we !== "all" ? "No matching applications" : be ? "Applications are unavailable" : "A little quiet here" }),
							/* @__PURE__ */ v.jsx("p", { children: Se || we !== "all" ? "Try a different search or status. Filters apply to loaded applications." : be ? "Try refreshing the list when the connection is available." : `No applications have been found in ${h}${i.historyEnabled ? " or the loaded history" : ""}.` }),
							(Se || we !== "all") && /* @__PURE__ */ v.jsx("button", {
								className: "button button-secondary",
								onClick: () => {
									Ce(""), Te("all");
								},
								children: "Clear filters"
							})
						]
					}) : /* @__PURE__ */ v.jsx("div", {
						className: "table-scroll",
						children: /* @__PURE__ */ v.jsxs("table", {
							className: "application-table workload-table",
							children: [
								/* @__PURE__ */ v.jsxs("caption", {
									className: "sr-only",
									children: [
										"Loaded Spark applications in ",
										h,
										"; archived applications may have no namespace."
									]
								}),
								/* @__PURE__ */ v.jsx("thead", { children: /* @__PURE__ */ v.jsxs("tr", { children: [
									/* @__PURE__ */ v.jsx("th", {
										scope: "col",
										"aria-sort": Ee === "name-asc" ? "ascending" : Ee === "name-desc" ? "descending" : void 0,
										children: "Application"
									}),
									/* @__PURE__ */ v.jsx("th", {
										scope: "col",
										children: "Status"
									}),
									/* @__PURE__ */ v.jsx("th", {
										scope: "col",
										className: "column-created",
										"aria-sort": Ee === "newest" ? "descending" : Ee === "oldest" ? "ascending" : void 0,
										children: "Created"
									}),
									/* @__PURE__ */ v.jsx("th", {
										scope: "col",
										className: "column-driver",
										children: "Driver"
									}),
									/* @__PURE__ */ v.jsx("th", {
										scope: "col",
										children: "Quick links"
									}),
									/* @__PURE__ */ v.jsx("th", {
										scope: "col",
										children: /* @__PURE__ */ v.jsx("span", {
											className: "sr-only",
											children: "Details"
										})
									})
								] }) }),
								/* @__PURE__ */ v.jsx("tbody", { children: Et.map((e) => /* @__PURE__ */ v.jsxs("tr", { children: [
									/* @__PURE__ */ v.jsxs("td", { children: [/* @__PURE__ */ v.jsx("button", {
										className: "application-name",
										onClick: () => ct(e.rowKey),
										children: e.name || e.app_id
									}), /* @__PURE__ */ v.jsxs("div", {
										className: "application-meta",
										children: [
											/* @__PURE__ */ v.jsx("span", {
												className: "mono",
												title: e.app_id,
												children: e.app_id
											}),
											e.sharedId && e.driver_pod && /* @__PURE__ */ v.jsx("span", {
												className: "mono",
												title: e.driver_pod,
												children: e.driver_pod
											}),
											e.source === "history" && /* @__PURE__ */ v.jsx("span", {
												className: "archive-label",
												children: i.embedded ? "Driver removed · task reference" : "Archived · namespace unknown"
											})
										]
									})] }),
									/* @__PURE__ */ v.jsx("td", { children: /* @__PURE__ */ v.jsx(j, { status: e.status }) }),
									/* @__PURE__ */ v.jsxs("td", {
										className: "column-created",
										children: [/* @__PURE__ */ v.jsx("time", {
											dateTime: e.created_at || void 0,
											title: e.created_at || void 0,
											children: M(e.created_at)
										}), e.started_at && (e.finished_at || e.status === "Running") && /* @__PURE__ */ v.jsxs("span", {
											className: "muted cell-secondary",
											children: [
												/* @__PURE__ */ v.jsx(D, { app: e }),
												" ",
												e.finished_at ? "runtime" : "elapsed"
											]
										})]
									}),
									/* @__PURE__ */ v.jsxs("td", {
										className: "column-driver",
										children: [/* @__PURE__ */ v.jsx("span", {
											className: "driver-label mono",
											title: e.driver_pod || void 0,
											children: e.driver_pod || "—"
										}), /* @__PURE__ */ v.jsx("span", {
											className: "muted cell-secondary",
											children: e.spark_version ? `Spark ${e.spark_version}` : e.source === "history" ? i.embedded ? "Task reference" : "History server" : "Kubernetes"
										})]
									}),
									/* @__PURE__ */ v.jsxs("td", { children: [e.sharedId && /* @__PURE__ */ v.jsx("span", {
										className: "muted",
										children: "Shared application ID"
									}), /* @__PURE__ */ v.jsx(_e, {
										app: e,
										config: i,
										transport: a,
										onOpenLogs: u
									})] }),
									/* @__PURE__ */ v.jsx("td", { children: /* @__PURE__ */ v.jsx("button", {
										className: "icon-button",
										"aria-label": `View details for ${e.name || e.app_id}`,
										onClick: () => ct(e.rowKey),
										children: /* @__PURE__ */ v.jsx(k, { name: "arrow" })
									}) })
								] }, e.rowKey)) })
							]
						})
					}),
					/* @__PURE__ */ v.jsxs("div", {
						className: "table-footer",
						children: [/* @__PURE__ */ v.jsxs("span", { children: [E ? "Loading…" : `Showing ${Et.length} of ${wt.length} loaded applications`, le && !E ? " · Loading history…" : ""] }), w && /* @__PURE__ */ v.jsxs("button", {
							className: "button button-secondary button-small",
							disabled: se || O,
							onClick: () => void bt(w),
							children: [se ? "Loading…" : "Load more", /* @__PURE__ */ v.jsx(k, { name: "arrow" })]
						})]
					})
				]
			}),
			/* @__PURE__ */ v.jsxs("div", {
				className: "page-footnote",
				children: [/* @__PURE__ */ v.jsxs("span", { children: [/* @__PURE__ */ v.jsx(k, { name: "clock" }), /* @__PURE__ */ v.jsx(te, {
					fetchedAt: rt,
					label: "Application list"
				})] }), /* @__PURE__ */ v.jsx("span", { children: "Counts reflect loaded applications, not the entire cluster." })]
			}),
			I && !P && /* @__PURE__ */ v.jsxs(ne, {
				title: I.name || I.app_id,
				onClose: () => ct(null),
				children: [
					/* @__PURE__ */ v.jsxs("div", {
						className: "detail-summary",
						children: [/* @__PURE__ */ v.jsx(j, { status: I.status }), /* @__PURE__ */ v.jsx("span", {
							className: "source-label",
							children: I.source === "history" ? i.embedded ? "Driver removed · task reference" : "Archived application" : "Kubernetes application"
						})]
					}),
					/* @__PURE__ */ v.jsxs("p", {
						className: "muted",
						children: [
							/* @__PURE__ */ v.jsx(te, {
								fetchedAt: I.source === "history" ? at : rt,
								label: "Application snapshot"
							}),
							" ",
							St ? "Auto-refresh ended because the application finished." : tt > 0 ? "Auto-refresh paused while details are open." : "Auto-refresh is off."
						]
					}),
					/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						"aria-disabled": O || le,
						onClick: () => {
							O || le || (bt(), xt());
						},
						children: "Refresh application snapshot"
					}),
					(I.source === "history" ? xe : be) && /* @__PURE__ */ v.jsx("p", {
						role: "alert",
						children: "Snapshot refresh failed. Previous application data is still shown."
					}),
					I.sharedId && /* @__PURE__ */ v.jsx("p", {
						className: "notice notice-warning",
						role: "status",
						children: "Multiple drivers share this application ID. Logs, Spark UI, history, Stop and Delete need a unique ID."
					}),
					/* @__PURE__ */ v.jsx(ye, { selected: I }),
					/* @__PURE__ */ v.jsxs("div", {
						className: "detail-links",
						children: [!i.embedded && I.source === "kubernetes" && I.driver_logs && I.driver_uid && I.driver_pod && I.namespace && /* @__PURE__ */ v.jsxs("a", {
							className: "text-link",
							href: o(i, {
								namespace: I.namespace,
								app_id: I.app_id,
								driver_pod: I.driver_pod,
								driver_uid: I.driver_uid
							}),
							children: ["View this run ", /* @__PURE__ */ v.jsx(k, { name: "arrow" })]
						}), /* @__PURE__ */ v.jsx(_e, {
							app: I,
							config: i,
							transport: a,
							onOpenLogs: u
						})]
					}),
					!i.embedded && e && I.source === "kubernetes" && I.driver_uid && /* @__PURE__ */ v.jsx(e, {
						app: I,
						config: i
					}, I.driver_uid),
					/* @__PURE__ */ v.jsx(de, {
						app: I,
						transport: a
					}),
					m(I) && (i.allowKill && I.status === "Running" || i.allowDelete) && /* @__PURE__ */ v.jsxs("div", {
						className: "dialog-actions destructive-actions",
						children: [i.allowKill && I.status === "Running" && /* @__PURE__ */ v.jsxs("button", {
							className: "button button-secondary",
							onClick: () => on(I, "kill"),
							children: [/* @__PURE__ */ v.jsx(k, { name: "stop" }), "Stop application"]
						}), i.allowDelete && /* @__PURE__ */ v.jsxs("button", {
							className: "button button-danger-outline",
							onClick: () => on(I, "delete"),
							children: [/* @__PURE__ */ v.jsx(k, { name: "trash" }), "Delete application"]
						})]
					})
				]
			}),
			P && /* @__PURE__ */ v.jsxs(ne, {
				title: P.action === "kill" ? "Stop this application?" : "Delete this application?",
				onClose: () => {
					F || lt(null);
				},
				className: "confirmation-dialog",
				children: [
					/* @__PURE__ */ v.jsx("div", {
						className: "confirmation-icon",
						children: /* @__PURE__ */ v.jsx(k, { name: P.action === "kill" ? "stop" : "trash" })
					}),
					/* @__PURE__ */ v.jsxs("p", { children: [
						/* @__PURE__ */ v.jsx("strong", { children: P.app.name || P.app.app_id }),
						" ",
						"in ",
						/* @__PURE__ */ v.jsx("strong", { children: P.app.namespace })
					] }),
					/* @__PURE__ */ v.jsxs("p", {
						className: "mono",
						children: [
							"Application ID: ",
							P.app.app_id,
							" · Driver pod:",
							" ",
							P.app.driver_pod || "Unknown"
						]
					}),
					/* @__PURE__ */ v.jsxs("p", {
						className: "muted",
						children: [
							/* @__PURE__ */ v.jsx(te, {
								fetchedAt: P.fetchedAt,
								label: "Application snapshot"
							}),
							" ",
							"Auto-refresh paused during confirmation."
						]
					}),
					/* @__PURE__ */ v.jsx("p", {
						className: "muted",
						children: P.action === "kill" ? "This stops the running driver. The application will stop processing, and its existing resources remain available for inspection." : "This removes the driver pod and its dependent resources. This action cannot be undone."
					}),
					!F && !nn && /* @__PURE__ */ v.jsx("p", {
						role: "alert",
						children: "The driver or available actions changed. Review the current application before trying again."
					}),
					!F && nn && !O && !ae && /* @__PURE__ */ v.jsxs("p", {
						role: "alert",
						children: [
							"Snapshot refresh failed. ",
							be,
							" Cancel and refresh the application snapshot before trying again."
						]
					}),
					dt && /* @__PURE__ */ v.jsx("div", {
						className: "notice notice-error",
						role: "alert",
						children: dt
					}),
					/* @__PURE__ */ v.jsxs("div", {
						className: "dialog-actions",
						children: [/* @__PURE__ */ v.jsx("button", {
							className: "button button-secondary",
							disabled: F,
							onClick: () => lt(null),
							children: "Cancel"
						}), /* @__PURE__ */ v.jsx("button", {
							className: "button button-danger",
							disabled: F || !rn,
							onClick: () => void an(),
							children: F ? "Working…" : P.action === "kill" ? "Stop application" : "Delete application"
						})]
					})
				]
			})
		]
	});
}
function ye({ selected: e }) {
	return /* @__PURE__ */ v.jsxs("dl", {
		className: "detail-grid",
		children: [[
			["Application ID", e.app_id],
			["Namespace", e.namespace || "Unknown · archived application"],
			["Created", M(e.created_at)],
			["Driver pod", e.driver_pod],
			["Image", e.image],
			["Spark version", e.spark_version],
			["Node", e.node_name],
			["Started", e.started_at && new Date(e.started_at).toLocaleString()],
			["Finished", e.finished_at && new Date(e.finished_at).toLocaleString()]
		].map(([e, t]) => /* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: e }), /* @__PURE__ */ v.jsx("dd", { children: t || "—" })] }, e)), /* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Duration" }), /* @__PURE__ */ v.jsx("dd", { children: /* @__PURE__ */ v.jsx(D, { app: e }) })] })]
	});
}
// src/Resources.tsx
var be = new Intl.NumberFormat(void 0, { maximumSignificantDigits: 4 });
function xe(e, t, n = 1) {
	let r = 0, i = 0;
	for (let { requests: a, attempt_hours: o } of e) {
		let e = a[t];
		e !== null && o !== null && (r += e * o / n, i++);
	}
	return {
		amount: i ? r : null,
		complete: i === e.length,
		label: i ? `${be.format(r)} (${i}/${e.length})` : "Unavailable"
	};
}
function N(e) {
	let t = e.trim();
	return t ? t.length <= 24 && /^(?:\d+(?:\.\d*)?|\.\d+)$/.test(t) ? Number(t) : NaN : null;
}
function Se({ cpu: e, memory: t, partial: n }) {
	let [i, a] = r.useState(""), [o, s] = r.useState(""), c = N(i), l = N(o), u = c != null && e.amount != null ? c * e.amount : null, d = l != null && t.amount != null ? l * t.amount : null, f = n || !e.complete || !t.complete || u == null || d == null;
	return /* @__PURE__ */ v.jsxs("details", {
		className: "resource-cost",
		children: [
			/* @__PURE__ */ v.jsx("summary", { children: "Estimate cost" }),
			/* @__PURE__ */ v.jsx("p", { children: "Use the same currency or unit for both rates. Blank rates are excluded. Rates stay in this panel until you refresh or close it." }),
			/* @__PURE__ */ v.jsxs("div", {
				className: "resource-grid",
				children: [/* @__PURE__ */ v.jsxs("label", { children: ["Rate per CPU core-hour", /* @__PURE__ */ v.jsx("input", {
					inputMode: "decimal",
					autoComplete: "off",
					"aria-invalid": Number.isNaN(c),
					value: i,
					onChange: (e) => a(e.target.value)
				})] }), /* @__PURE__ */ v.jsxs("label", { children: ["Rate per GiB-hour", /* @__PURE__ */ v.jsx("input", {
					inputMode: "decimal",
					autoComplete: "off",
					"aria-invalid": Number.isNaN(l),
					value: o,
					onChange: (e) => s(e.target.value)
				})] })]
			}),
			Number.isNaN(c) || Number.isNaN(l) ? /* @__PURE__ */ v.jsx("p", {
				role: "alert",
				children: "Use nonnegative rates with a decimal point, up to 24 characters."
			}) : (c != null || l != null) && /* @__PURE__ */ v.jsx("output", { children: u == null && d == null ? "Cost unavailable for the selected rates." : /* @__PURE__ */ v.jsxs(v.Fragment, { children: [/* @__PURE__ */ v.jsxs("strong", { children: [
				f ? "Partial cost estimate" : "Estimated cost",
				" ·",
				" ",
				be.format((u ?? 0) + (d ?? 0))
			] }), /* @__PURE__ */ v.jsxs("span", { children: [
				"CPU ",
				u == null ? "excluded" : be.format(u),
				" · Memory",
				" ",
				d == null ? "excluded" : be.format(d)
			] })] }) })
		]
	});
}
function Ce({ pods: e, incomplete: t }) {
	let n = e.flatMap((e) => e.containers), r = xe(n, "cpu_cores"), i = xe(n, "memory_mib", 1024), a = e.some((e) => e.reasons.some((e) => e.includes("OOMKilled"))), o = n.some(({ usage: e, limits: t }) => e?.memory_mib != null && !!t.memory_mib && e.memory_mib >= t.memory_mib * .9), s = n.some(({ usage: e, requests: t }) => e?.cpu_cores != null && !!t.cpu_cores && e.cpu_cores > t.cpu_cores), c = n.some(({ usage: e, requests: t }) => e?.cpu_cores != null && !!t.cpu_cores && e.cpu_cores < t.cpu_cores * .25);
	return /* @__PURE__ */ v.jsxs("div", {
		className: "resource-summary",
		children: [
			/* @__PURE__ */ v.jsxs("strong", { children: [
				"Estimated requests · Driver + ",
				e.length - 1,
				" ",
				e.length === 2 ? "executor" : "executors"
			] }),
			/* @__PURE__ */ v.jsxs("div", {
				className: "resource-grid",
				children: [/* @__PURE__ */ v.jsxs("div", { children: ["CPU core-hours", /* @__PURE__ */ v.jsx("strong", { children: r.label })] }), /* @__PURE__ */ v.jsxs("div", { children: ["GiB-hours", /* @__PURE__ */ v.jsx("strong", { children: i.label })] })]
			}),
			/* @__PURE__ */ v.jsx("p", {
				className: "muted",
				children: "Containers counted / inspected. Latest attempts only. Deleted pods and earlier attempts are excluded."
			}),
			/* @__PURE__ */ v.jsx(Se, {
				cpu: r,
				memory: i,
				partial: t || e.some((e) => e.restarts !== 0)
			}),
			a ? /* @__PURE__ */ v.jsx("p", { children: "Memory kill recorded. Check container limits, heap and Spark memory overhead before resizing." }) : o && /* @__PURE__ */ v.jsx("p", { children: "Memory reached 90% of a limit. Check peak usage and Spark memory overhead." }),
			s && /* @__PURE__ */ v.jsx("p", { children: "CPU exceeds a request. Check for sustained demand and throttling during busy stages." }),
			c && /* @__PURE__ */ v.jsx("p", { children: "CPU is below 25% of a request. Check task parallelism and skew across busy stages before reducing cores." }),
			/* @__PURE__ */ v.jsx("p", {
				className: "muted",
				children: "Compare several representative samples before changing requests. Missing or stale metrics appear as —."
			})
		]
	});
}
function we({ container: e, metric: t }) {
	let n = e.usage?.[t], r = e.requests[t], i = e.limits[t], a = n != null && r ? n / r * 100 : null;
	return /* @__PURE__ */ v.jsxs("div", { children: [
		/* @__PURE__ */ v.jsx("span", { children: t === "cpu_cores" ? "CPU cores" : "Memory MiB" }),
		/* @__PURE__ */ v.jsxs("strong", { children: [
			n == null ? "—" : be.format(n),
			" /",
			" ",
			r == null ? "—" : be.format(r)
		] }),
		/* @__PURE__ */ v.jsx("div", {
			className: "resource-track",
			"aria-hidden": "true",
			children: a !== null && /* @__PURE__ */ v.jsx("span", {
				className: a > 100 ? "over-request" : "",
				style: { width: `${Math.min(a, 100)}%` }
			})
		}),
		/* @__PURE__ */ v.jsxs("span", {
			className: "muted",
			children: [
				a == null ? "" : `${be.format(a)}% · `,
				"Limit",
				" ",
				i == null ? "—" : be.format(i)
			]
		})
	] });
}
function Te({ pod: e }) {
	return /* @__PURE__ */ v.jsxs("article", {
		className: "resource-pod",
		children: [
			/* @__PURE__ */ v.jsxs("h4", { children: [
				e.role === "driver" ? "Driver" : "Executor",
				" · ",
				e.name
			] }),
			/* @__PURE__ */ v.jsxs("p", { children: [
				e.phase,
				" · ",
				e.node ?? "No node assigned",
				" · Restarts",
				" ",
				e.restarts ?? "—"
			] }),
			e.reasons.map((e, t) => /* @__PURE__ */ v.jsx("p", {
				className: "resource-reason",
				children: e
			}, t)),
			/* @__PURE__ */ v.jsx("p", {
				className: "muted",
				children: e.sampled_at ? `Sample ${new Date(e.sampled_at).toLocaleString()} · ${e.window_seconds}s window` : "Usage unavailable"
			}),
			e.containers.map((e) => /* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsxs("div", {
				className: "muted",
				children: [e.name, " · Usage / request"]
			}), /* @__PURE__ */ v.jsxs("div", {
				className: "resource-grid",
				children: [/* @__PURE__ */ v.jsx(we, {
					container: e,
					metric: "cpu_cores"
				}), /* @__PURE__ */ v.jsx(we, {
					container: e,
					metric: "memory_mib"
				})]
			})] }, e.name))
		]
	});
}
function Ee({ pods: e }) {
	let [t, n] = r.useState(""), i = t.trim().toLowerCase(), a = e.filter((e) => [
		e.name,
		e.role,
		e.node,
		e.phase,
		...e.reasons
	].some((e) => e?.toLowerCase().includes(i)));
	return /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
		e.length > 1 && /* @__PURE__ */ v.jsx("input", {
			type: "search",
			"aria-label": "Filter pod details",
			placeholder: "Pod, role, node, phase or reason",
			value: t,
			onChange: (e) => n(e.target.value)
		}),
		i && /* @__PURE__ */ v.jsxs("p", {
			className: "muted",
			role: "status",
			children: [
				a.length,
				" of ",
				e.length,
				" pods match. Estimates include all inspected pods."
			]
		}),
		a.map((e) => /* @__PURE__ */ v.jsx(Te, { pod: e }, e.uid))
	] });
}
function et({ url: e, app: t }) {
	let [n, i] = r.useState(0), [a, o] = r.useState(null), [s, l] = r.useState(null), { namespace: d, driver_pod: f, driver_uid: p } = t;
	r.useEffect(() => {
		if (!n) return;
		let t = new AbortController(), r = window.setTimeout(() => {
			t.abort(), l("Resource snapshot timed out. Please try again.");
		}, 2e4);
		return async function() {
			let n = await (await u(await fetch(e, {
				signal: t.signal,
				credentials: "same-origin",
				cache: "no-store"
			}))).json(), r = n?.pods?.[0];
			if (n?.namespace !== d || r?.role !== "driver" || r.uid !== p || r.name !== f) throw Error("Driver identity changed. Refresh the application snapshot.");
			t.signal.aborted || o(n);
		}().catch((e) => {
			t.signal.aborted || l(c(e));
		}).finally(() => window.clearTimeout(r)), () => {
			window.clearTimeout(r), t.abort();
		};
	}, [
		n,
		e,
		d,
		f,
		p
	]);
	let m = !!n && !a && !s;
	function h(e) {
		o(null), l(null), i(e);
	}
	return /* @__PURE__ */ v.jsxs("section", {
		className: "resource-panel",
		"aria-label": "Resources and executors",
		children: [
			/* @__PURE__ */ v.jsxs("div", {
				className: "resource-actions",
				children: [/* @__PURE__ */ v.jsx("button", {
					className: "button button-secondary",
					"aria-expanded": !!n,
					onClick: () => h(+!n),
					children: n ? "Hide resources" : "Resources and executors"
				}), !!n && /* @__PURE__ */ v.jsx("button", {
					className: "button button-secondary",
					"aria-disabled": m,
					onClick: () => !m && h(n + 1),
					children: s ? "Retry resources" : "Refresh resources"
				})]
			}),
			m && /* @__PURE__ */ v.jsx("p", {
				role: "status",
				children: "Reading pod requests and usage…"
			}),
			s && /* @__PURE__ */ v.jsx("p", {
				className: "notice notice-error",
				role: "alert",
				children: s
			}),
			a && /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
				/* @__PURE__ */ v.jsxs("p", {
					className: "muted",
					children: ["Snapshot · ", new Date(a.observed_at).toLocaleString()]
				}),
				a.incomplete && /* @__PURE__ */ v.jsx("p", {
					className: "notice",
					role: "status",
					children: "Partial snapshot. Some executors could not be verified, read or included within the 20-pod executor limit."
				}),
				/* @__PURE__ */ v.jsx(Ce, {
					pods: a.pods,
					incomplete: a.incomplete
				}),
				/* @__PURE__ */ v.jsx(Ee, { pods: a.pods })
			] })
		]
	});
}
function tt({ config: e, app: t }) {
	if (e.embedded || t.source !== "kubernetes" || !t.namespace || !t.driver_pod || !t.driver_uid) return null;
	let n = new URLSearchParams({ driver_uid: t.driver_uid }), r = a(e.basePath, `/webserver/api/apps/${encodeURIComponent(t.namespace)}/pods/${encodeURIComponent(t.driver_pod)}/resources?${n}`);
	return /* @__PURE__ */ v.jsx(et, {
		url: r,
		app: t
	}, r);
}
// src/RunReceipt.tsx
function nt({ run: e }) {
	let { namespace: t, app_id: n, driver_pod: r, driver_uid: i } = e;
	return /* @__PURE__ */ v.jsxs("button", {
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
		children: [/* @__PURE__ */ v.jsx(k, { name: "download" }), "Download receipt"]
	});
}
// src/RunView.tsx
function rt(e, t, n) {
	let [i, o] = r.useState(), [s, c] = r.useState(""), [d, f] = r.useState(!1), [p, m] = r.useState(0);
	return r.useEffect(() => {
		let r, i = 0, s = new AbortController();
		async function d() {
			f(!0);
			let d = 0;
			try {
				let r = await (await u(await fetch(a(e, `/webserver/api/apps/${encodeURIComponent(t.namespace)}/pods/${encodeURIComponent(t.driver_pod)}`), {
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
				}), i = 0, ["Succeeded", "Failed"].includes(r.status) || (d = n);
			} catch (e) {
				if (s.signal.aborted) return;
				o(void 0);
				let t = e instanceof l ? e.status : null;
				(t === 429 || t !== null && t >= 500 || e instanceof TypeError || e instanceof DOMException && e.name === "TimeoutError") && n > 0 && i < 3 ? (d = n * 2 ** i++, c(`Unable to verify this driver. Retrying in ${d}s.`)) : c(t === 404 ? "The driver was not found. Its final status is unknown." : "Unable to verify this driver. Check access and refresh to try again.");
			} finally {
				s.signal.aborted || (f(!1), d > 0 && (r = window.setTimeout(p, d * 1e3)));
			}
		}
		function p() {
			document.hidden ? document.addEventListener("visibilitychange", p, {
				once: !0,
				signal: s.signal
			}) : d();
		}
		return p(), () => {
			s.abort(), window.clearTimeout(r);
		};
	}, [
		e,
		t,
		n,
		p
	]), {
		snapshot: i,
		error: s,
		loading: d,
		refresh: () => m((e) => e + 1)
	};
}
function it({ config: e, run: t }) {
	let [n, i] = r.useState("");
	return /* @__PURE__ */ v.jsxs("div", {
		className: "run-actions",
		children: [
			/* @__PURE__ */ v.jsxs("button", {
				className: "button button-secondary",
				onClick: async function() {
					let n = new URL(o(e, t), window.location.origin).href;
					try {
						await navigator.clipboard.writeText(n), i("Run link copied.");
					} catch {
						i("Copy unavailable. Bookmark this page or download the receipt.");
					}
				},
				children: [/* @__PURE__ */ v.jsx(k, { name: "copy" }), " Copy run link"]
			}),
			/* @__PURE__ */ v.jsx(nt, { run: t }),
			/* @__PURE__ */ v.jsx("span", {
				className: "muted",
				role: "status",
				children: n
			})
		]
	});
}
function at({ config: e, run: t, transport: n }) {
	let { snapshot: r, error: i, loading: o, refresh: s } = rt(e.basePath, t, e.refreshInterval), c = r?.app, l = c && ["Succeeded", "Failed"].includes(c.status);
	return /* @__PURE__ */ v.jsxs("section", {
		className: "run-view",
		children: [
			/* @__PURE__ */ v.jsxs("header", {
				className: "page-heading",
				children: [/* @__PURE__ */ v.jsxs("div", { children: [
					/* @__PURE__ */ v.jsxs("div", {
						className: "eyebrow",
						children: [t.namespace, " / DRIVER"]
					}),
					/* @__PURE__ */ v.jsx("h1", { children: c?.name || t.app_id }),
					/* @__PURE__ */ v.jsxs("p", {
						className: "page-description",
						children: ["Run identity · ", /* @__PURE__ */ v.jsx("span", {
							className: "mono",
							children: t.driver_uid
						})]
					})
				] }), /* @__PURE__ */ v.jsxs("button", {
					className: "button button-secondary refresh-button",
					disabled: o,
					onClick: s,
					children: [/* @__PURE__ */ v.jsx(k, {
						name: "refresh",
						className: o ? "spinning" : ""
					}), " Refresh"]
				})]
			}),
			i ? /* @__PURE__ */ v.jsx("div", {
				role: "alert",
				className: "notice notice-error",
				children: i
			}) : c ? /* @__PURE__ */ v.jsxs("div", {
				className: "run-card",
				children: [
					/* @__PURE__ */ v.jsxs("div", {
						className: "run-state",
						children: [/* @__PURE__ */ v.jsx(j, { status: c.status }), /* @__PURE__ */ v.jsxs("span", {
							className: "muted",
							children: [
								/* @__PURE__ */ v.jsx(te, {
									label: "Driver",
									fetchedAt: r.at
								}),
								" ",
								l ? "Live refresh ended." : e.refreshInterval > 0 ? `Updates every ${e.refreshInterval}s.` : "Auto-refresh is off."
							]
						})]
					}),
					/* @__PURE__ */ v.jsx(it, {
						config: e,
						run: t
					}),
					/* @__PURE__ */ v.jsx(ye, { selected: c }),
					/* @__PURE__ */ v.jsx(tt, {
						config: e,
						app: c
					}),
					/* @__PURE__ */ v.jsx(de, {
						app: c,
						transport: n
					}, c.status)
				]
			}) : /* @__PURE__ */ v.jsx("p", {
				role: "status",
				children: "Verifying driver…"
			}),
			/* @__PURE__ */ v.jsxs("a", {
				className: "text-link",
				href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(t.namespace)}`),
				children: [
					/* @__PURE__ */ v.jsx(k, { name: "back" }),
					" All applications in ",
					t.namespace
				]
			})
		]
	});
}
// src/submitJob.ts
var ot = 1048576, st = "spark-on-k8s/v1", ct = "SparkJob", P = {
	cpu: "1",
	memory: "1024",
	memory_overhead: "512"
}, lt = [
	"IfNotPresent",
	"Always",
	"Never"
];
function F(e, t = "Use a SparkJob JSON template with supported fields.") {
	if (!e) throw Error(t);
}
function ut(e, t) {
	let n = 0, r;
	try {
		r = JSON.parse(e, (e, t) => (t && typeof t == "object" && !Array.isArray(t) && (n += Object.keys(t).length), t));
	} catch {
		throw Error(`${t} must be valid JSON.`);
	}
	for (let t of e.matchAll(/"(?:[^"\\]|\\.)*"(\s*:)?/g)) t[1] && n--;
	return F(n === 0, `${t} must have unique keys.`), r;
}
function dt(e, t) {
	return F(e && typeof e == "object" && !Array.isArray(e)), t && F(Object.keys(e).every((e) => t.includes(e)), "Unsupported template fields. Use the remote CLI for jobs with advanced allocation settings."), e;
}
function ft(e, t) {
	return e === void 0 && t !== void 0 ? t : (F(typeof e == "string" && e.trim() && !/[\r\n]/.test(e)), e);
}
function pt(e, t = 0) {
	return F(typeof e == "number" && Number.isSafeInteger(e) && e >= t, `Enter a whole number of at least ${t} for each resource or count.`), String(e);
}
function mt(e = {}) {
	let t = dt(e, Object.keys(P));
	return {
		cpu: t.cpu === void 0 ? P.cpu : pt(t.cpu, 1),
		memory: t.memory === void 0 ? P.memory : pt(t.memory, 1),
		memory_overhead: t.memory_overhead === void 0 ? P.memory_overhead : pt(t.memory_overhead)
	};
}
var ht = [
	"spark.sql.shuffle.partitions",
	"spark.default.parallelism",
	"spark.sql.adaptive.enabled",
	"spark.sql.adaptive.coalescePartitions.enabled",
	"spark.sql.autoBroadcastJoinThreshold",
	"spark.sql.broadcastTimeout",
	"spark.sql.session.timeZone"
];
function gt(e) {
	let t = e.app_arguments === void 0 ? [] : e.app_arguments;
	F(Array.isArray(t) && t.every((e) => typeof e == "string"), "Arguments must be a JSON list of strings, such as [\"--date\", \"2026-04-15\"].");
	let n = dt(e.spark_conf === void 0 ? {} : e.spark_conf);
	F(Object.entries(n).every(([e, t]) => ht.includes(e) && (typeof t == "string" || typeof t == "boolean" || Number.isSafeInteger(t))), "Use supported Spark tuning keys with string, integer or boolean values.");
	let r = dt(e.driver_labels === void 0 ? {} : e.driver_labels);
	return F(Object.values(r).every((e) => typeof e == "string"), "Label values must be strings."), {
		...t.length && { app_arguments: t },
		...Object.keys(n).length && { spark_conf: n },
		...Object.keys(r).length && { driver_labels: r }
	};
}
function _t(e, t) {
	let n = dt(ut(e, "Template"), [
		"apiVersion",
		"kind",
		"metadata",
		"spec"
	]);
	F(n.apiVersion === st && n.kind === ct);
	let r = ft(dt(n.metadata, ["name"]).name), i = dt(n.spec, [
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
	]), a = ft(i.namespace, "default");
	F((!t.namespaces || t.namespaces.includes(a)) && (t.namespaceEditable !== !1 || a === t.namespace), "This template uses a namespace outside the current console scope.");
	let o = ft(i.service_account, "spark");
	F([
		r,
		a,
		o
	].every((e) => e.length <= 63), "Job name, namespace and service account must each be at most 63 characters.");
	let s = ft(i.image_pull_policy, lt[0]);
	F(lt.includes(s));
	let c = dt(i.executor_instances === void 0 ? {} : i.executor_instances, [
		"initial",
		"min",
		"max"
	]), l = c.max !== void 0 || c.min !== void 0, u = c.min === void 0 ? "0" : pt(c.min);
	F(!l || c.max !== void 0, "Dynamic allocation requires a maximum executor count.");
	let d = gt(i);
	return {
		name: r,
		namespace: a,
		image: ft(i.image),
		app_path: ft(i.app_path),
		service_account: o,
		class_name: ft(i.class_name, ""),
		image_pull_policy: s,
		max_runtime: i.max_runtime === void 0 ? "" : pt(i.max_runtime, 1),
		driver_resources: mt(i.driver_resources),
		executor_resources: mt(i.executor_resources),
		dynamic: l,
		min: u,
		max: l ? pt(c.max) : "4",
		initial: c.initial === void 0 ? l ? u : "2" : pt(c.initial),
		app_arguments: JSON.stringify(d.app_arguments) ?? "",
		spark_conf: JSON.stringify(d.spark_conf) ?? "",
		driver_labels: JSON.stringify(d.driver_labels) ?? ""
	};
}
function vt(e) {
	return {
		cpu: +e.cpu,
		memory: +e.memory,
		memory_overhead: +e.memory_overhead
	};
}
function yt(e) {
	let { name: t, namespace: n, image: r, app_path: i, service_account: a, class_name: o, image_pull_policy: s, max_runtime: c, initial: l, dynamic: u, min: d, max: f, app_arguments: p, spark_conf: m, driver_labels: h } = e;
	F(!u || +d <= +l && +l <= +f, "Initial executors must fall between the minimum and maximum.");
	let g = {
		namespace: n,
		service_account: a,
		image: r,
		app_path: i,
		image_pull_policy: s,
		...o && { class_name: o },
		...c && { max_runtime: +c },
		driver_resources: vt(e.driver_resources),
		executor_resources: vt(e.executor_resources),
		executor_instances: {
			initial: +l,
			...u && {
				min: +d,
				max: +f
			}
		},
		...gt({
			app_arguments: ut(p || "[]", "Arguments"),
			spark_conf: ut(m || "{}", "Spark configuration"),
			driver_labels: ut(h || "{}", "Driver labels")
		})
	}, _ = {
		apiVersion: st,
		kind: ct,
		metadata: { name: t },
		spec: g
	}, v = JSON.stringify(_, null, 2) + "\n";
	return F(new Blob([v]).size <= ot, "The job exceeds the 1 MiB request limit."), {
		json: v,
		job: _
	};
}
function bt(e) {
	let t = (e) => JSON.stringify(e).replace(/[\u007f-\u009f\u2028\u2029\ufffe\uffff]/g, (e) => "\\u" + e.charCodeAt(0).toString(16).padStart(4, "0"));
	return [
		`apiVersion: ${st}`,
		`kind: ${ct}`,
		"metadata:",
		`  name: ${t(e.metadata.name)}`,
		"spec:",
		...Object.entries(e.spec).map(([e, n]) => `  ${e}: ${t(n)}`),
		""
	].join("\n");
}
var xt = class extends Error {};
async function St(e, t, n, r) {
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
	if ((i.status === 403 && o.error?.code === "policy_denied" || i.status === 422 && o.error?.code === "invalid_job") && typeof o.error.message == "string" && o.error.message) throw new xt(o.error.message);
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
var Ct = "button button-secondary", wt = "button submit-primary", Tt = {
	type: "number",
	required: !0,
	min: 0,
	max: 2 ** 53 - 1
}, Et = {
	required: !0,
	maxLength: 63,
	pattern: "[a-z0-9]([a-z0-9\\-]*[a-z0-9])?",
	title: "Use lowercase letters, digits and internal hyphens."
};
function I({ draft: e }) {
	let { driver_resources: t, executor_resources: n, initial: r, min: i, max: a, dynamic: o } = e, s = +(o ? a : r), c = +t.cpu + s * +n.cpu, l = +t.memory + +t.memory_overhead + s * (+n.memory + +n.memory_overhead), u = [t, n].every((e) => +e.cpu >= 1 && +e.memory >= 1 && e.memory_overhead && +e.memory_overhead >= 0) && r && +r >= 0 && (!o || i && a && +i >= 0 && +i <= +r && +r <= +a) && [
		c,
		l,
		s,
		+r,
		...o ? [+i] : [],
		...Object.values(t).map(Number),
		...Object.values(n).map(Number)
	].every(Number.isSafeInteger);
	return /* @__PURE__ */ v.jsxs("section", {
		className: "submit-card submit-estimate",
		children: [
			/* @__PURE__ */ v.jsxs("h2", { children: [/* @__PURE__ */ v.jsx(k, { name: "layers" }), "Estimated peak"] }),
			/* @__PURE__ */ v.jsxs("dl", { children: [
				/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "CPU cores" }), /* @__PURE__ */ v.jsx("dd", { children: u ? c.toLocaleString() : "—" })] }),
				/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Memory · MiB" }), /* @__PURE__ */ v.jsx("dd", { children: u ? l.toLocaleString() : "—" })] }),
				/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Executors" }), /* @__PURE__ */ v.jsx("dd", { children: u ? s.toLocaleString() : "—" })] })
			] }),
			/* @__PURE__ */ v.jsxs("p", { children: [
				"Includes the driver, ",
				o ? "maximum" : "fixed",
				" executor count and memory overhead. Quota availability is unknown."
			] })
		]
	});
}
function en({ config: e }) {
	let [t, n] = r.useState(() => function(e) {
		return {
			name: "",
			namespace: e,
			service_account: "spark",
			image: "",
			app_path: "",
			image_pull_policy: lt[0],
			class_name: "",
			max_runtime: "",
			driver_resources: P,
			executor_resources: P,
			dynamic: !1,
			initial: "2",
			min: "0",
			max: "4",
			app_arguments: "",
			driver_labels: "",
			spark_conf: ""
		};
	}(e.namespace)), [i, s] = r.useState(""), [l, u] = r.useState(!1), d = r.useRef(!1), [f, p] = r.useState(), [m, h] = r.useState(), [g, _] = r.useState(null), y = r.useRef(null), b = r.useRef(null), x = r.useRef(null), S = e.namespaceEditable === !1 ? [e.namespace] : e.namespaces;
	function C(e) {
		d.current || (p(void 0), s(""), _(null), n({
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
		if (d.current || r === "submit" && !f || (r === "json" || r === "yaml") && !b.current?.reportValidity()) return;
		d.current = !0, u(!0), s(""), _(null);
		let i = !1, a = !1;
		try {
			if (r instanceof File) {
				if (r.size > 1048576) throw Error("Choose a JSON template up to 1 MiB.");
				n(_t(await r.text(), e));
				return;
			}
			let o = f?.request ?? yt(t);
			if (r === "json" || r === "yaml") {
				ae(r === "json" ? o.json : bt(o.job), `${t.name}.${r}`);
				return;
			}
			i = !0;
			let s = await St(e, o, r, _);
			"resources" in s ? p({
				request: o,
				preview: s
			}) : (a = !0, h(s));
		} catch (e) {
			if (p(void 0), r === "submit" && !(e instanceof xt)) a = !0, h("unknown");
			else {
				let t = i && !(e instanceof xt);
				s(t ? "Could not verify the plan. Check your gateway connection and access." : c(e)), requestAnimationFrame(() => x.current?.focus());
			}
		} finally {
			u(!1), d.current = a;
		}
	}
	let E = g && /* @__PURE__ */ v.jsxs("p", {
		className: "mono",
		children: ["Request ID · ", g]
	});
	if (m) {
		let n = m === "unknown";
		return /* @__PURE__ */ v.jsxs("section", {
			className: "submit-card submit-result",
			role: n ? "alert" : "status",
			children: [
				/* @__PURE__ */ v.jsxs("div", {
					className: "eyebrow",
					children: [
						t.namespace,
						" / ",
						t.name
					]
				}),
				/* @__PURE__ */ v.jsx("h1", { children: n ? "Submission outcome unknown" : "Job submitted" }),
				n ? /* @__PURE__ */ v.jsx("p", { children: "The job may already be running. Inspect existing applications and ask an operator to check for partial resources before retrying." }) : /* @__PURE__ */ v.jsxs(v.Fragment, { children: [/* @__PURE__ */ v.jsxs("p", { children: ["Application ID · ", /* @__PURE__ */ v.jsx("strong", { children: m.app_id })] }), /* @__PURE__ */ v.jsxs("p", { children: ["Driver pod · ", m.driver_pod] })] }),
				E,
				!n && !m.driver_uid && /* @__PURE__ */ v.jsx("p", { children: "The server did not return a driver UID. A verified receipt is unavailable." }),
				/* @__PURE__ */ v.jsxs("div", {
					className: "submit-buttons",
					children: [
						!n && m.driver_uid && /* @__PURE__ */ v.jsxs("a", {
							className: wt,
							href: o(e, {
								...m,
								driver_uid: m.driver_uid
							}),
							children: ["View this run ", /* @__PURE__ */ v.jsx(k, { name: "arrow" })]
						}),
						/* @__PURE__ */ v.jsxs("a", {
							className: !n && m.driver_uid ? Ct : wt,
							href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(t.namespace)}`),
							children: ["View applications ", /* @__PURE__ */ v.jsx(k, { name: "arrow" })]
						}),
						!n && m.driver_uid && /* @__PURE__ */ v.jsx(nt, { run: {
							...m,
							driver_uid: m.driver_uid
						} })
					]
				})
			]
		});
	}
	return /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
		/* @__PURE__ */ v.jsxs("header", {
			className: "page-heading submit-heading",
			children: [
				/* @__PURE__ */ v.jsxs("div", { children: [
					/* @__PURE__ */ v.jsx("div", {
						className: "eyebrow",
						children: "SPARK JOBS"
					}),
					/* @__PURE__ */ v.jsxs("h1", { children: ["Submit a job", /* @__PURE__ */ v.jsx("span", {
						className: "heading-dot",
						children: "."
					})] }),
					/* @__PURE__ */ v.jsx("p", {
						className: "page-description",
						children: "Build a SparkJob and review the server plan before starting a run."
					})
				] }),
				/* @__PURE__ */ v.jsxs("button", {
					className: Ct,
					disabled: l,
					onClick: () => y.current?.click(),
					children: [/* @__PURE__ */ v.jsx(k, { name: "logs" }), "Import JSON template"]
				}),
				/* @__PURE__ */ v.jsx("input", {
					hidden: !0,
					ref: y,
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
		/* @__PURE__ */ v.jsxs("form", {
			className: "submit-layout",
			ref: b,
			autoComplete: "off",
			onSubmit: (e) => {
				e.preventDefault(), T("plan");
			},
			children: [/* @__PURE__ */ v.jsxs("fieldset", {
				disabled: l || !!f,
				className: "submit-fields",
				children: [
					/* @__PURE__ */ v.jsxs("section", {
						className: "submit-card",
						children: [/* @__PURE__ */ v.jsxs("h2", { children: [/* @__PURE__ */ v.jsx(k, { name: "grid" }), "Application"] }), /* @__PURE__ */ v.jsxs("div", {
							className: "submit-grid",
							children: [
								/* @__PURE__ */ v.jsxs("label", {
									className: "submit-span",
									children: ["Job name", /* @__PURE__ */ v.jsx("input", {
										...w("name"),
										...Et,
										pattern: "[a-z]([a-z0-9\\-]*[a-z0-9])?",
										title: "Start with a lowercase letter. Use lowercase letters, digits and internal hyphens.",
										placeholder: "daily-report"
									})]
								}),
								/* @__PURE__ */ v.jsxs("label", { children: ["Namespace", S ? /* @__PURE__ */ v.jsx("select", {
									...w("namespace"),
									disabled: S.length === 1,
									required: !0,
									children: S.map((e) => /* @__PURE__ */ v.jsx("option", { children: e }, e))
								}) : /* @__PURE__ */ v.jsx("input", {
									...w("namespace"),
									...Et
								})] }),
								/* @__PURE__ */ v.jsxs("label", { children: ["Service account", /* @__PURE__ */ v.jsx("input", {
									...w("service_account"),
									...Et
								})] }),
								/* @__PURE__ */ v.jsxs("label", {
									className: "submit-span",
									children: ["Container image", /* @__PURE__ */ v.jsx("input", {
										...w("image"),
										required: !0,
										pattern: "\\S+",
										placeholder: "registry.example.com/data/report:1.0"
									})]
								}),
								/* @__PURE__ */ v.jsxs("label", {
									className: "submit-span",
									children: ["Application path", /* @__PURE__ */ v.jsx("input", {
										...w("app_path"),
										required: !0,
										pattern: "local:///.+",
										placeholder: "local:///opt/jobs/report.py",
										title: "Use a local:/// path inside the image."
									})]
								}),
								/* @__PURE__ */ v.jsxs("label", { children: ["Java class (optional)", /* @__PURE__ */ v.jsx("input", {
									...w("class_name"),
									placeholder: "com.example.Report"
								})] }),
								/* @__PURE__ */ v.jsxs("label", { children: ["Image pull policy", /* @__PURE__ */ v.jsx("select", {
									...w("image_pull_policy"),
									children: lt.map((e) => /* @__PURE__ */ v.jsx("option", { children: e }, e))
								})] })
							]
						})]
					}),
					/* @__PURE__ */ v.jsxs("section", {
						className: "submit-card",
						children: [
							/* @__PURE__ */ v.jsxs("h2", { children: [/* @__PURE__ */ v.jsx(k, { name: "layers" }), "Resources"] }),
							["driver_resources", "executor_resources"].map((e) => {
								let n = e === "driver_resources" ? "Driver" : "Per executor";
								return /* @__PURE__ */ v.jsxs("div", {
									className: "submit-grid submit-resources",
									children: [/* @__PURE__ */ v.jsx("strong", { children: n }), [
										"cpu",
										"memory",
										"memory_overhead"
									].map((r, i) => {
										let a = [
											"Cores",
											"Memory (MiB)",
											"Overhead (MiB)"
										][i];
										return /* @__PURE__ */ v.jsxs("label", { children: [a, /* @__PURE__ */ v.jsx("input", {
											...Tt,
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
							/* @__PURE__ */ v.jsxs("div", {
								className: "submit-grid",
								children: [
									/* @__PURE__ */ v.jsxs("label", { children: ["Allocation", /* @__PURE__ */ v.jsxs("select", {
										value: t.dynamic ? "dynamic" : "fixed",
										onChange: (e) => C({ dynamic: e.target.value === "dynamic" }),
										children: [/* @__PURE__ */ v.jsx("option", {
											value: "fixed",
											children: "Fixed"
										}), /* @__PURE__ */ v.jsx("option", {
											value: "dynamic",
											children: "Dynamic"
										})]
									})] }),
									/* @__PURE__ */ v.jsxs("label", { children: [t.dynamic ? "Initial executors" : "Executors", /* @__PURE__ */ v.jsx("input", {
										...Tt,
										...w("initial")
									})] }),
									t.dynamic && /* @__PURE__ */ v.jsxs(v.Fragment, { children: [/* @__PURE__ */ v.jsxs("label", { children: ["Minimum executors", /* @__PURE__ */ v.jsx("input", {
										...Tt,
										...w("min")
									})] }), /* @__PURE__ */ v.jsxs("label", { children: ["Maximum executors", /* @__PURE__ */ v.jsx("input", {
										...Tt,
										...w("max")
									})] })] }),
									/* @__PURE__ */ v.jsxs("label", {
										className: "submit-span",
										children: ["Driver deadline (seconds, optional)", /* @__PURE__ */ v.jsx("input", {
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
					/* @__PURE__ */ v.jsxs("section", {
						className: "submit-card",
						children: [
							/* @__PURE__ */ v.jsxs("h2", { children: [/* @__PURE__ */ v.jsx(k, { name: "terminal" }), "Arguments and settings"] }),
							/* @__PURE__ */ v.jsx("p", { children: "Optional JSON values must match the server policy. Keep credentials and secrets out of the job and its downloads." }),
							/* @__PURE__ */ v.jsxs("label", { children: ["Arguments", /* @__PURE__ */ v.jsx("textarea", {
								rows: 2,
								...w("app_arguments"),
								placeholder: "[\"--date\", \"2026-04-15\"]"
							})] }),
							/* @__PURE__ */ v.jsxs("label", { children: ["Spark configuration", /* @__PURE__ */ v.jsx("textarea", {
								rows: 2,
								...w("spark_conf"),
								placeholder: "{\"spark.sql.shuffle.partitions\": 16}"
							})] }),
							/* @__PURE__ */ v.jsxs("label", { children: ["Required driver labels", /* @__PURE__ */ v.jsx("textarea", {
								rows: 2,
								...w("driver_labels"),
								placeholder: "{\"cost-center\": \"cc-1001\"}"
							})] })
						]
					})
				]
			}), /* @__PURE__ */ v.jsxs("aside", {
				className: "submit-aside",
				children: [/* @__PURE__ */ v.jsx(I, { draft: t }), /* @__PURE__ */ v.jsxs("section", {
					className: "submit-card",
					children: [
						/* @__PURE__ */ v.jsxs("button", {
							type: "submit",
							className: wt,
							disabled: l || !!f,
							children: [
								l && !f ? "Working…" : "Plan job",
								" ",
								/* @__PURE__ */ v.jsx(k, { name: "arrow" })
							]
						}),
						/* @__PURE__ */ v.jsx("p", { children: "Checks the job against policy without creating Kubernetes resources." }),
						i && /* @__PURE__ */ v.jsxs("div", {
							role: "alert",
							ref: x,
							tabIndex: -1,
							children: [i, E]
						}),
						/* @__PURE__ */ v.jsxs("div", {
							className: "submit-buttons",
							children: [/* @__PURE__ */ v.jsxs("button", {
								type: "button",
								className: Ct,
								disabled: l,
								onClick: () => T("json"),
								children: [/* @__PURE__ */ v.jsx(k, { name: "download" }), "JSON template"]
							}), /* @__PURE__ */ v.jsxs("button", {
								type: "button",
								className: Ct,
								disabled: l,
								onClick: () => T("yaml"),
								children: [/* @__PURE__ */ v.jsx(k, { name: "download" }), "YAML"]
							})]
						})
					]
				})]
			})]
		}),
		f && /* @__PURE__ */ v.jsxs(ne, {
			title: "Review job plan",
			className: "submit-review",
			onClose: () => {
				d.current || p(void 0);
			},
			children: [
				/* @__PURE__ */ v.jsx("p", { children: "Policy checks passed. Submission starts a new run with its own application ID." }),
				/* @__PURE__ */ v.jsxs("dl", { children: [
					/* @__PURE__ */ v.jsx("dt", { children: "Job" }),
					/* @__PURE__ */ v.jsx("dd", { children: t.name }),
					/* @__PURE__ */ v.jsx("dt", { children: "Namespace" }),
					/* @__PURE__ */ v.jsx("dd", { children: t.namespace }),
					/* @__PURE__ */ v.jsx("dt", { children: "Service account" }),
					/* @__PURE__ */ v.jsx("dd", { children: t.service_account }),
					/* @__PURE__ */ v.jsx("dt", { children: "Image" }),
					/* @__PURE__ */ v.jsx("dd", { children: t.image }),
					/* @__PURE__ */ v.jsx("dt", { children: "Application" }),
					/* @__PURE__ */ v.jsx("dd", { children: t.app_path }),
					/* @__PURE__ */ v.jsx("dt", { children: "Server peak" }),
					/* @__PURE__ */ v.jsx("dd", { children: f.preview.peak ? `${f.preview.peak.cpu_cores} cores · ${f.preview.peak.memory_mib} MiB` : "Unavailable" })
				] }),
				/* @__PURE__ */ v.jsxs("details", { children: [/* @__PURE__ */ v.jsx("summary", { children: "Review exact job JSON" }), /* @__PURE__ */ v.jsx("pre", { children: f.request.json })] }),
				/* @__PURE__ */ v.jsxs("details", { children: [/* @__PURE__ */ v.jsx("summary", { children: "Planned Kubernetes resources" }), /* @__PURE__ */ v.jsx("pre", { children: JSON.stringify(f.preview.resources, null, 2) })] }),
				/* @__PURE__ */ v.jsxs("div", {
					className: "dialog-actions",
					children: [/* @__PURE__ */ v.jsx("button", {
						className: Ct,
						disabled: l,
						onClick: () => p(void 0),
						children: "Back to edit"
					}), /* @__PURE__ */ v.jsxs("button", {
						className: wt,
						disabled: l,
						onClick: () => T("submit"),
						children: [/* @__PURE__ */ v.jsx(k, { name: "play" }), l ? "Submitting…" : "Submit job"]
					})]
				})
			]
		})
	] });
}
// src/ConnectServers.tsx
var tn = "/webserver/api/connect", nn = 900, rn = [
	"Running",
	"Pending",
	"Failed",
	"Succeeded",
	"Deleting",
	"Unknown"
];
function an(e) {
	return e.status === "deleting" ? "Deleting" : e.driver_phase || "Unknown";
}
function on(e, t) {
	return e.status === "terminated" || e.status === "deleting" || e.max_runtime == null || e.remaining_seconds == null ? 1e400 : t + e.remaining_seconds * 1e3;
}
function sn(e, t) {
	let n = Math.max(e.observed, t);
	return Math.max(0, Math.ceil((e.deadline - n) / 1e3));
}
function cn(e) {
	if (e < 60) return `${e}s`;
	if (e < 3600) return `${Math.floor(e / 60)}m`;
	let t = Math.floor(e / 3600);
	return t >= 24 ? `${Math.floor(t / 24)}d ${t % 24}h` : `${t}h ${Math.floor(e / 60) % 60}m`;
}
function ln({ server: e, now: t }) {
	let { max_runtime: n, status: r } = e;
	if (n == null) return /* @__PURE__ */ v.jsx("span", {
		className: "muted",
		children: "No runtime limit"
	});
	if (r === "terminated" || r === "deleting") return /* @__PURE__ */ v.jsxs("span", { children: [cn(n), " limit"] });
	if (!Number.isFinite(e.deadline)) return /* @__PURE__ */ v.jsxs("span", { children: [cn(n), " limit · Deadline unknown"] });
	let i = sn(e, t);
	return /* @__PURE__ */ v.jsxs("div", {
		className: i <= nn ? "connect-warning" : "",
		children: [
			/* @__PURE__ */ v.jsx("strong", { children: i ? `${cn(i)} left` : "Deadline reached" }),
			" ·",
			" ",
			cn(n),
			" limit",
			/* @__PURE__ */ v.jsx("progress", {
				"aria-label": "Runtime used",
				max: n,
				value: n - i
			})
		]
	});
}
function un({ config: e, onNamespaceChange: t }) {
	let { namespace: n } = e, [i, o] = r.useState(n), [s, l] = r.useState([]), [d, f] = r.useState(""), [p, m] = r.useState("all"), [h, g] = r.useState(!1), [_, y] = r.useState("default"), [b, x] = r.useState(null), [S, C] = r.useState(!1), [w, T] = r.useState(null), [E, ee] = r.useState(!0), [D, te] = r.useState(""), [O, A] = r.useState(""), [ne, re] = r.useState(Date.now), ie = r.useRef(null), ae = r.useCallback(async (t) => {
		ie.current?.abort();
		let r = new AbortController();
		ie.current = r, ee(!0), te(""), t || (x(null), l([]));
		try {
			let i = new URLSearchParams({ namespace: n });
			t && i.set("continue_from", t);
			let o = await (await u(await fetch(a(e.basePath, tn + "?" + i), {
				signal: AbortSignal.any([r.signal, AbortSignal.timeout(3e4)]),
				credentials: "same-origin"
			}))).json();
			if (r.signal.aborted) return;
			if (!Array.isArray(o?.items) || o.items.some((e) => e?.namespace !== n || typeof e.app_id != "string" || typeof e.driver_uid != "string" || !e.driver_uid)) throw Error("Invalid server list for this namespace.");
			let s = Date.now(), c = o.items.map((e) => ({
				...e,
				observed: s,
				deadline: on(e, s)
			}));
			l((e) => t ? [...e, ...c] : c), x(o.next_cursor), C(o.allow_delete === !0 && e.allowDelete), re(s);
		} catch (e) {
			r.signal.aborted || te(c(e));
		} finally {
			r.signal.aborted || ee(!1);
		}
	}, [
		e.basePath,
		n,
		e.allowDelete
	]);
	r.useEffect(() => {
		ae();
		let e = window.setInterval(() => re(Date.now()), 1e4);
		return () => {
			ie.current?.abort(), window.clearInterval(e);
		};
	}, [ae]);
	let oe = r.useMemo(() => _ === "deadline" ? [...s].sort((e, t) => e.deadline - t.deadline) : s, [s, _]), se = d.trim().toLowerCase(), ce = oe.filter((e) => sn(e, ne) <= nn), le = (h ? ce : oe).filter((e) => (p === "all" || an(e) === p) && (!se || e.app_id.toLowerCase().includes(se) || e.name?.toLowerCase().includes(se))), ue = !!se || p !== "all" || h;
	return /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
		/* @__PURE__ */ v.jsxs("header", {
			className: "page-heading",
			children: [/* @__PURE__ */ v.jsxs("div", { children: [
				/* @__PURE__ */ v.jsx("div", {
					className: "eyebrow",
					children: "SPARK ON KUBERNETES"
				}),
				/* @__PURE__ */ v.jsxs("h1", {
					tabIndex: -1,
					children: ["Spark Connect", /* @__PURE__ */ v.jsx("span", {
						className: "heading-dot",
						children: "."
					})]
				}),
				/* @__PURE__ */ v.jsx("p", {
					className: "page-description",
					children: "Inspect labeled server drivers. Verify a receipt to check Services and session activity."
				})
			] }), /* @__PURE__ */ v.jsxs("button", {
				className: "button button-secondary refresh-button",
				disabled: E,
				onClick: () => {
					A(""), ae();
				},
				children: [/* @__PURE__ */ v.jsx(k, {
					name: "refresh",
					className: E ? "spinning" : ""
				}), " Refresh"]
			})]
		}),
		/* @__PURE__ */ v.jsxs("div", {
			className: "scope-bar connect-scope",
			children: [e.namespaceEditable === !1 ? /* @__PURE__ */ v.jsxs("span", {
				className: "namespace-label",
				children: ["Namespace ", /* @__PURE__ */ v.jsx("strong", { children: n })]
			}) : /* @__PURE__ */ v.jsxs("form", {
				className: "namespace-form",
				onSubmit: (e) => {
					e.preventDefault(), t(i);
				},
				children: [/* @__PURE__ */ v.jsxs("label", {
					htmlFor: "connect-scope",
					children: [/* @__PURE__ */ v.jsx(k, { name: "layers" }), " Namespace"]
				}), e.namespaces?.length ? /* @__PURE__ */ v.jsx("select", {
					id: "connect-scope",
					value: n,
					onChange: (e) => t(e.target.value),
					children: e.namespaces.map((e) => /* @__PURE__ */ v.jsx("option", { children: e }, e))
				}) : /* @__PURE__ */ v.jsxs(v.Fragment, { children: [/* @__PURE__ */ v.jsx("input", {
					id: "connect-scope",
					value: i,
					onChange: (e) => o(e.target.value),
					maxLength: 63,
					pattern: "[a-z0-9](([a-z0-9]|-)*[a-z0-9])?",
					required: !0,
					autoComplete: "off",
					spellCheck: !1
				}), /* @__PURE__ */ v.jsx("button", {
					type: "submit",
					className: "button button-small button-secondary",
					disabled: !i || i === n,
					children: "Apply"
				})] })]
			}), /* @__PURE__ */ v.jsxs("button", {
				className: `button button-small ${h ? "button-active" : "button-secondary"}`,
				"aria-pressed": h,
				onClick: () => g(!h),
				children: [
					/* @__PURE__ */ v.jsx(k, { name: "clock" }),
					" 15 min left or less · ",
					ce.length,
					" loaded"
				]
			})]
		}),
		O && /* @__PURE__ */ v.jsx("p", {
			role: "status",
			className: "notice notice-info",
			children: O
		}),
		D && /* @__PURE__ */ v.jsx("p", {
			role: "alert",
			className: "notice notice-error",
			children: D
		}),
		!D && !s.length && !b && !E && /* @__PURE__ */ v.jsxs("div", {
			role: "status",
			className: "empty-state",
			children: [
				"No Connect drivers found in ",
				n,
				"."
			]
		}),
		s.length > 0 && /* @__PURE__ */ v.jsxs("section", {
			className: "applications-card connect-list",
			"aria-label": "Connect servers",
			children: [
				/* @__PURE__ */ v.jsxs("div", {
					className: "table-toolbar application-controls",
					children: [/* @__PURE__ */ v.jsxs("div", {
						className: "section-title",
						children: [/* @__PURE__ */ v.jsx("h2", { children: "Servers" }), /* @__PURE__ */ v.jsxs("span", {
							className: "count-pill",
							role: "status",
							children: [
								ue && `${le.length} of `,
								s.length,
								" loaded",
								b ? " · More available" : ""
							]
						})]
					}), /* @__PURE__ */ v.jsxs("div", {
						className: "table-filters",
						children: [
							/* @__PURE__ */ v.jsxs("label", {
								className: "search-field",
								children: [
									/* @__PURE__ */ v.jsx(k, { name: "search" }),
									/* @__PURE__ */ v.jsx("span", {
										className: "sr-only",
										children: "Search loaded Connect servers"
									}),
									/* @__PURE__ */ v.jsx("input", {
										type: "search",
										placeholder: "Name or application ID…",
										value: d,
										onChange: (e) => f(e.target.value)
									})
								]
							}),
							/* @__PURE__ */ v.jsxs("label", {
								className: "status-select",
								children: [/* @__PURE__ */ v.jsx("span", {
									className: "sr-only",
									children: "Filter by driver status"
								}), /* @__PURE__ */ v.jsxs("select", {
									value: p,
									onChange: (e) => m(e.target.value),
									children: [/* @__PURE__ */ v.jsx("option", {
										value: "all",
										children: "All statuses"
									}), rn.map((e) => /* @__PURE__ */ v.jsx("option", { children: e }, e))]
								})]
							}),
							/* @__PURE__ */ v.jsxs("label", {
								className: "status-select",
								children: [/* @__PURE__ */ v.jsx("span", {
									className: "sr-only",
									children: "Sort loaded Connect servers"
								}), /* @__PURE__ */ v.jsxs("select", {
									value: _,
									onChange: (e) => y(e.target.value),
									children: [/* @__PURE__ */ v.jsx("option", {
										value: "default",
										children: "Default order"
									}), /* @__PURE__ */ v.jsx("option", {
										value: "deadline",
										children: "Deadline first"
									})]
								})]
							})
						]
					})]
				}),
				!le.length && /* @__PURE__ */ v.jsxs("div", {
					className: "empty-state",
					children: [
						/* @__PURE__ */ v.jsx("h3", { children: "No matching servers on loaded pages" }),
						b && /* @__PURE__ */ v.jsx("p", { children: "Load more to search additional servers." }),
						/* @__PURE__ */ v.jsx("button", {
							className: "button button-secondary",
							onClick: () => {
								f(""), m("all"), g(!1);
							},
							children: "Clear filters"
						})
					]
				}),
				le.map((e) => {
					let t = Math.max(0, Math.floor((ne - e.observed) / 1e3));
					return /* @__PURE__ */ v.jsxs("article", {
						className: "connect-row",
						children: [
							/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("h2", { children: e.name || e.app_id }), /* @__PURE__ */ v.jsx("span", {
								className: "mono",
								children: e.app_id
							})] }),
							/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx(j, { status: an(e) }), /* @__PURE__ */ v.jsxs("span", {
								className: "muted",
								children: [e.spark_version && `Spark ${e.spark_version} · `, e.age_seconds == null ? "Age unknown" : `Age ${cn(e.age_seconds + t)}`]
							})] }),
							/* @__PURE__ */ v.jsx(ln, {
								server: e,
								now: ne
							}),
							/* @__PURE__ */ v.jsxs("button", {
								className: "button button-secondary button-small",
								disabled: E,
								onClick: () => T(e),
								"aria-label": `Inspect ${e.app_id}`,
								children: ["Inspect ", /* @__PURE__ */ v.jsx(k, { name: "arrow" })]
							})
						]
					}, e.driver_uid);
				})
			]
		}),
		E && /* @__PURE__ */ v.jsx("p", {
			role: "status",
			className: "empty-state",
			children: "Loading servers…"
		}),
		b && !E && /* @__PURE__ */ v.jsx("button", {
			className: "button button-secondary connect-more",
			onClick: () => void ae(b),
			children: "Load more"
		}),
		w && /* @__PURE__ */ v.jsx(fn, {
			server: w,
			config: e,
			allowDelete: S,
			close: () => T(null),
			onDeleted: (e) => {
				T(null), A(e), ae();
			}
		})
	] });
}
async function dn(e, t) {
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
function fn({ server: e, config: t, allowDelete: n, close: i, onDeleted: o }) {
	let [s, l] = r.useState(null), [d, f] = r.useState(!1), [p, m] = r.useState(""), [h, g] = r.useState(!1), [_, y] = r.useState(""), { namespace: b, app_id: x } = e, S = s?.observation, C = tn + "/" + encodeURIComponent(b) + "/" + encodeURIComponent(x);
	async function w(n, r) {
		return (await u(await fetch(a(t.basePath, C + (r ? "" : "/status")), {
			method: r ? "DELETE" : "POST",
			credentials: "same-origin",
			redirect: "error",
			signal: AbortSignal.timeout(3e4),
			headers: {
				"Content-Type": "application/json",
				"X-Spark-Driver-Uid": e.driver_uid,
				...r ? { "X-Spark-Confirm-Delete": x } : {}
			},
			body: n
		}))).json();
	}
	async function T(t) {
		m(""), f(!0), l(null);
		try {
			let n = await dn(t, e), r = await w(n, !1);
			if (!Array.isArray(r?.missing) || typeof r.status != "string" || typeof r.endpoint != "string" || r.missing.some((e) => typeof e != "string") || r.activity != null && ![r.activity.active_sessions, r.activity.active_operations].every((e) => Number.isSafeInteger(e) && e >= 0)) throw Error("Invalid server status. Verify the receipt again.");
			l({
				receipt: n,
				observation: r
			});
		} catch (e) {
			m(c(e));
		} finally {
			f(!1);
		}
	}
	async function E() {
		if (s && n && _ === x && !d) {
			f(!0);
			try {
				let e = await w(s.receipt, !0);
				if (e.status === "absent") o(`${x} is already absent.`);
				else if (e.status === "deletion_requested") o(`Deletion requested for ${x}. Kubernetes cleanup can take time.`);
				else throw Error("Unexpected response.");
			} catch (e) {
				m(`${c(e)} Deletion could be incomplete. Verify the receipt again before retrying.`), l(null), g(!1), y("");
			} finally {
				f(!1);
			}
		}
	}
	return /* @__PURE__ */ v.jsxs(ne, {
		title: h ? "Delete Connect server?" : e.name || x,
		onClose: () => {
			d || i();
		},
		className: "connect-dialog",
		children: [
			/* @__PURE__ */ v.jsxs("dl", {
				className: "detail-grid",
				children: [
					/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Application ID" }), /* @__PURE__ */ v.jsx("dd", {
						className: "mono",
						children: x
					})] }),
					/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Namespace" }), /* @__PURE__ */ v.jsx("dd", { children: b })] }),
					/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Driver" }), /* @__PURE__ */ v.jsx("dd", { children: e.driver_pod })] }),
					/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Driver UID" }), /* @__PURE__ */ v.jsx("dd", {
						className: "mono",
						children: e.driver_uid
					})] }),
					!h && /* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Image" }), /* @__PURE__ */ v.jsx("dd", { children: e.image || "Unknown" })] })
				]
			}),
			p && /* @__PURE__ */ v.jsx("p", {
				role: "alert",
				className: "notice notice-error",
				children: p
			}),
			!h && /* @__PURE__ */ v.jsxs("label", {
				className: "connect-input",
				children: [
					"Server receipt",
					/* @__PURE__ */ v.jsx("span", {
						className: "muted",
						children: "Choose the JSON file saved by connect server create. The API checks the recorded resource identities."
					}),
					/* @__PURE__ */ v.jsx("input", {
						type: "file",
						accept: ".json,application/json",
						disabled: d,
						onChange: (e) => {
							let t = e.target.files?.[0];
							e.target.value = "", t && T(t);
						}
					})
				]
			}),
			d && /* @__PURE__ */ v.jsx("p", {
				role: "status",
				children: h ? "Requesting deletion…" : "Verifying receipt…"
			}),
			S && /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
				S.missing.length ? /* @__PURE__ */ v.jsxs("p", {
					className: "notice notice-warning",
					role: "status",
					children: ["Missing resources · ", S.missing.join(", ")]
				}) : /* @__PURE__ */ v.jsxs("p", {
					className: "notice notice-success",
					role: "status",
					children: ["Resource identities verified · ", S.status]
				}),
				/* @__PURE__ */ v.jsxs("dl", {
					className: "detail-grid",
					children: [
						/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Active sessions" }), /* @__PURE__ */ v.jsx("dd", { children: S.activity?.active_sessions ?? "Unknown" })] }),
						/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Active operations" }), /* @__PURE__ */ v.jsx("dd", { children: S.activity?.active_operations ?? "Unknown" })] }),
						S.driver_reason && /* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Driver reason" }), /* @__PURE__ */ v.jsx("dd", { children: S.driver_reason })] })
					]
				}),
				!h && S.missing.length === 0 && /* @__PURE__ */ v.jsxs("p", {
					className: "connect-endpoint",
					children: [
						"Private endpoint ",
						/* @__PURE__ */ v.jsx("code", { children: S.endpoint }),
						" · Query readiness unchecked"
					]
				}),
				n && s && !S.missing.includes("driver") && (h ? /* @__PURE__ */ v.jsxs(v.Fragment, { children: [/* @__PURE__ */ v.jsxs("label", {
					className: "connect-input",
					children: [
						"Type ",
						x,
						" to confirm",
						/* @__PURE__ */ v.jsx("span", {
							className: "muted",
							children: "This stops the driver and removes its Services. Activity can change. Connected clients will lose their sessions."
						}),
						/* @__PURE__ */ v.jsx("input", {
							autoComplete: "off",
							spellCheck: !1,
							value: _,
							onChange: (e) => y(e.target.value),
							disabled: d
						})
					]
				}), /* @__PURE__ */ v.jsxs("div", {
					className: "dialog-actions",
					children: [/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						disabled: d,
						onClick: () => {
							g(!1), y("");
						},
						children: "Cancel"
					}), /* @__PURE__ */ v.jsx("button", {
						className: "button button-danger",
						disabled: d || _ !== x,
						onClick: () => void E(),
						children: "Confirm deletion"
					})]
				})] }) : /* @__PURE__ */ v.jsx("div", {
					className: "dialog-actions destructive-actions",
					children: /* @__PURE__ */ v.jsx("button", {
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
var pn = /* @__PURE__ */ e(((e) => {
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
})), mn = /* @__PURE__ */ e(((e, t) => {
	t.exports = pn();
})), hn = /* @__PURE__ */ e(((e) => {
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
})), gn = /* @__PURE__ */ e(((e, t) => {
	function n() {
		if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ < "u" && typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE == "function") try {
			__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(n);
		} catch (e) {
			console.error(e);
		}
	}
	n(), t.exports = hn();
})), _n = /* @__PURE__ */ e(((e) => {
	var t = mn(), r = n(), i = gn();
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
	var w = Object.assign, T = Symbol.for("react.element"), E = Symbol.for("react.transitional.element"), ee = Symbol.for("react.portal"), D = Symbol.for("react.fragment"), te = Symbol.for("react.strict_mode"), O = Symbol.for("react.profiler"), k = Symbol.for("react.consumer"), A = Symbol.for("react.context"), ne = Symbol.for("react.forward_ref"), re = Symbol.for("react.suspense"), ie = Symbol.for("react.suspense_list"), ae = Symbol.for("react.memo"), oe = Symbol.for("react.lazy"), se = Symbol.for("react.activity"), ce = Symbol.for("react.legacy_hidden"), le = Symbol.for("react.memo_cache_sentinel"), ue = Symbol.for("react.view_transition"), de = Symbol.for("react.recoverable"), fe = Symbol.iterator;
	function pe(e) {
		return typeof e != "object" || !e ? null : typeof (e = fe && e[fe] || e["@@iterator"]) == "function" ? e : null;
	}
	var me = Symbol.for("react.client.reference");
	function he(e) {
		if (e == null) return null;
		if (typeof e == "function") return e.$$typeof === me ? null : e.displayName || e.name || null;
		if (typeof e == "string") return e;
		switch (e) {
			case D: return "Fragment";
			case O: return "Profiler";
			case te: return "StrictMode";
			case re: return "Suspense";
			case ie: return "SuspenseList";
			case se: return "Activity";
			case ue: return "ViewTransition";
		}
		if (typeof e == "object") switch (e.$$typeof) {
			case ee: return "Portal";
			case A: return e.displayName || "Context";
			case k: return (e._context.displayName || "Context") + ".Consumer";
			case ne:
				var t = e.render;
				return e = e.displayName, e ||= (e = t.displayName || t.name || "") === "" ? "ForwardRef" : "ForwardRef(" + e + ")";
			case ae: return (t = e.displayName || null) === null ? he(e.type) || "Memo" : t;
			case oe:
				t = e._payload, e = e._init;
				try {
					return he(e(t));
				} catch {}
		}
		return null;
	}
	var ge = Array.isArray, j = r.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE, M = i.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE, _e = {
		pending: !1,
		data: null,
		method: null,
		action: null
	}, ve = [], ye = -1;
	function be(e) {
		return { current: e };
	}
	function xe(e) {
		0 > ye || (e.current = ve[ye], ve[ye] = null, ye--);
	}
	function N(e, t) {
		ye++, ve[ye] = e.current, e.current = t;
	}
	var Se = be(null), Ce = be(null), we = be(null), Te = be(null);
	function Ee(e, t) {
		switch (N(we, t), N(Ce, e), N(Se, null), t.nodeType) {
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
		xe(Se), N(Se, e);
	}
	function et() {
		xe(Se), xe(Ce), xe(we);
	}
	function tt(e) {
		var t = e.memoizedState;
		t !== null && (_5._currentValue = t.memoizedState, N(Te, e)), t = Se.current;
		var n = ab(t, e.type);
		t !== n && (N(Ce, e), N(Se, n));
	}
	function nt(e) {
		Ce.current === e && (xe(Se), xe(Ce)), Te.current === e && (xe(Te), _5._currentValue = _e);
	}
	var rt, it;
	function at(e) {
		if (rt === void 0) try {
			throw Error();
		} catch (e) {
			var t = e.stack.trim().match(/\n( *(at )?)/);
			rt = t && t[1] || "", it = -1 < e.stack.indexOf("\n    at") ? " (<anonymous>)" : -1 < e.stack.indexOf("@") ? "@unknown:0:0" : "";
		}
		return "\n" + rt + e + it;
	}
	var ot = !1;
	function st(e, t) {
		if (!e || ot) return "";
		ot = !0;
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
			ot = !1, Error.prepareStackTrace = n;
		}
		return (n = e ? e.displayName || e.name : "") ? at(n) : "";
	}
	function ct(e, t) {
		switch (e.tag) {
			case 26:
			case 27:
			case 5: return at(e.type);
			case 16: return at("Lazy");
			case 13: return e.child !== t && t !== null ? at("Suspense Fallback") : at("Suspense");
			case 19: return at("SuspenseList");
			case 0:
			case 15: return st(e.type, !1);
			case 11: return st(e.type.render, !1);
			case 1: return st(e.type, !0);
			case 31: return at("Activity");
			case 30: return at("ViewTransition");
			default: return "";
		}
	}
	function P(e) {
		try {
			var t = "", n = null;
			do
				t += ct(e, n), n = e, e = e.return;
			while (e);
			return t;
		} catch (e) {
			return "\nError generating stack: " + e.message + "\n" + e.stack;
		}
	}
	var lt = Object.prototype.hasOwnProperty, F = t.unstable_scheduleCallback, ut = t.unstable_cancelCallback, dt = t.unstable_shouldYield, ft = t.unstable_requestPaint, pt = t.unstable_now, mt = t.unstable_getCurrentPriorityLevel, ht = t.unstable_ImmediatePriority, gt = t.unstable_UserBlockingPriority, _t = t.unstable_NormalPriority, vt = t.unstable_LowPriority, yt = t.unstable_IdlePriority, bt = t.log, xt = t.unstable_setDisableYieldValue, St = null, Ct = null;
	function wt(e) {
		if (typeof bt == "function" && xt(e), Ct && typeof Ct.setStrictMode == "function") try {
			Ct.setStrictMode(St, e);
		} catch {}
	}
	var Tt = Math.clz32 ? Math.clz32 : function(e) {
		return (e >>>= 0) == 0 ? 32 : 31 - (Et(e) / I | 0) | 0;
	}, Et = Math.log, I = Math.LN2, en = 256, tn = 262144, nn = 4194304;
	function rn(e) {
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
	function an(e, t, n) {
		var r = e.pendingLanes;
		if (r === 0) return 0;
		var i = 0, a = e.suspendedLanes, o = e.pingedLanes;
		e = e.warmLanes;
		var s = r & 0x7ffffff;
		return s === 0 ? (s = r & ~a) === 0 ? o === 0 ? n || (n = r & ~e) !== 0 && (i = rn(n)) : i = rn(o) : i = rn(s) : (r = s & ~a) === 0 ? (o &= s) === 0 ? n || (n = s & ~e) !== 0 && (i = rn(n)) : i = rn(o) : i = rn(r), i === 0 ? 0 : t !== 0 && t !== i && (t & a) === 0 && (a = i & -i, n = t & -t, a >= n || a === 32 && n & 4194048) ? t : i;
	}
	function on(e, t) {
		return (e.pendingLanes & ~(e.suspendedLanes & ~e.pingedLanes) & t) === 0;
	}
	function sn(e, t) {
		t & 8 && (t |= t & 32);
		var n = e.entangledLanes;
		if (n !== 0) for (e = e.entanglements, n &= t; 0 < n;) {
			var r = 31 - Tt(n), i = 1 << r;
			t |= e[r], n &= ~i;
		}
		return t;
	}
	function cn(e, t) {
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
	function ln() {
		var e = nn;
		return !((nn <<= 1) & 62914560) && (nn = 4194304), e;
	}
	function un(e) {
		for (var t = [], n = 0; 31 > n; n++) t.push(e);
		return t;
	}
	function dn(e, t) {
		e.pendingLanes |= t, t !== 268435456 && (e.suspendedLanes = 0, e.pingedLanes = 0, e.warmLanes = 0);
	}
	function fn(e, t, n, r, i, a) {
		var o = e.pendingLanes;
		e.pendingLanes = n, e.suspendedLanes = 0, e.pingedLanes = 0, e.warmLanes = 0, e.expiredLanes &= n, e.entangledLanes &= n, e.errorRecoveryDisabledLanes &= n, e.shellSuspendCounter = 0;
		var s = e.entanglements, c = e.expirationTimes, l = e.hiddenUpdates;
		for (n = o & ~n; 0 < n;) {
			var u = 31 - Tt(n), d = 1 << u;
			s[u] = 0, c[u] = -1;
			var f = l[u];
			if (f !== null) for (l[u] = null, u = 0; u < f.length; u++) {
				var p = f[u];
				p !== null && (p.lane &= -536870913);
			}
			n &= ~d;
		}
		r !== 0 && pn(e, r, 0), a !== 0 && i === 0 && e.tag !== 0 && (e.suspendedLanes |= a & ~(o & ~t));
	}
	function pn(e, t, n) {
		e.pendingLanes |= t, e.suspendedLanes &= ~t;
		var r = 31 - Tt(t);
		e.entangledLanes |= t, e.entanglements[r] = e.entanglements[r] | 0x40000000 | n & 261930;
	}
	function hn(e, t) {
		var n = e.entangledLanes |= t;
		for (e = e.entanglements; n;) {
			var r = 31 - Tt(n), i = 1 << r;
			i & t | e[r] & t && (e[r] |= t), n &= ~i;
		}
	}
	function _n(e, t) {
		var n = t & -t;
		return ((n = n & 42 ? 1 : vn(n)) & (e.suspendedLanes | t)) === 0 ? n : 0;
	}
	function vn(e) {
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
	function yn(e) {
		return e &= -e, 2 < e ? 8 < e ? e & 0x7ffffff ? 32 : 268435456 : 8 : 2;
	}
	function bn() {
		var e = M.p;
		return e === 0 ? (e = window.event) === void 0 ? 32 : a7(e.type) : e;
	}
	function xn(e, t) {
		var n = M.p;
		try {
			return M.p = e, t();
		} finally {
			M.p = n;
		}
	}
	var Sn = Math.random().toString(36).slice(2), Cn = "__reactFiber$" + Sn, wn = "__reactProps$" + Sn, Tn = "__reactContainer$" + Sn, En = "__reactEvents$" + Sn, er = "__reactListeners$" + Sn, tr = "__reactHandles$" + Sn, nr = "__reactResources$" + Sn, rr = "__reactMarker$" + Sn, ir = "__reactLoad$" + Sn;
	function ar(e) {
		delete e[Cn], delete e[wn], delete e[er], delete e[tr];
	}
	function or(e) {
		var t;
		if (t = e[Cn]) return t;
		for (var n = e.parentNode; n;) {
			if (t = n[Tn] || n[Cn]) {
				if (n = t.alternate, t.child !== null || n !== null && n.child !== null) for (e = ax(e); e !== null;) {
					if (n = e[Cn]) return n;
					e = ax(e);
				}
				return t;
			}
			e = n, n = e.parentNode;
		}
		return null;
	}
	function sr(e) {
		if (e = e[Cn] || e[Tn]) {
			var t = e.tag;
			if (t === 5 || t === 6 || t === 13 || t === 31 || t === 26 || t === 27 || t === 3) return e;
		}
		return null;
	}
	function cr(e) {
		var t = e.tag;
		if (t === 5 || t === 26 || t === 27 || t === 6) return e.stateNode;
		throw Error(a(33));
	}
	function lr(e) {
		var t = e[nr];
		return t ||= e[nr] = {
			hoistableStyles: /* @__PURE__ */ new Map(),
			hoistableScripts: /* @__PURE__ */ new Map()
		};
	}
	function ur(e) {
		e[rr] = !0;
	}
	function dr(e) {
		e[ir] = void 0;
	}
	var fr = /* @__PURE__ */ new Set(), pr = {};
	function mr(e, t) {
		hr(e, t), hr(e + "Capture", t);
	}
	function hr(e, t) {
		for (pr[e] = t, e = 0; e < t.length; e++) fr.add(t[e]);
	}
	var gr = RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"), _r = {}, vr = {};
	function yr(e) {
		return lt.call(vr, e) ? !0 : lt.call(_r, e) ? !1 : gr.test(e) ? vr[e] = !0 : (_r[e] = !0, !1);
	}
	var L = !1;
	function br() {
		var e = L;
		return L = !1, e;
	}
	function xr(e, t, n) {
		if (yr(t)) {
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
	function Sr(e, t, n) {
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
	function Cr(e, t, n, r) {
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
	function wr(e) {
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
	function Tr(e) {
		var t = e.type;
		return (e = e.nodeName) && e.toLowerCase() === "input" && (t === "checkbox" || t === "radio");
	}
	function Er(e, t, n) {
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
	function ei(e) {
		if (!e._valueTracker) {
			var t = Tr(e) ? "checked" : "value";
			e._valueTracker = Er(e, t, "" + e[t]);
		}
	}
	function ti(e) {
		if (!e) return !1;
		var t = e._valueTracker;
		if (!t) return !0;
		var n = t.getValue(), r = "";
		return e && (r = Tr(e) ? e.checked ? "true" : "false" : e.value), (e = r) !== n && (t.setValue(e), !0);
	}
	var ni = /[\n"\\]/g;
	function ri(e) {
		return e.replace(ni, function(e) {
			return "\\" + e.charCodeAt(0).toString(16) + " ";
		});
	}
	function ii(e, t, n, r, i, a, o, s) {
		e.name = "", o != null && typeof o != "function" && typeof o != "symbol" && typeof o != "boolean" ? e.type = o : e.removeAttribute("type"), t == null ? o !== "submit" && o !== "reset" || e.removeAttribute("value") : o === "number" ? (t === 0 && e.value === "" || e.value != t) && (e.value = "" + wr(t)) : e.value !== "" + wr(t) && (e.value = "" + wr(t)), t == null ? n == null ? r != null && e.removeAttribute("value") : oi(e, wr(n)) : o === "number" && e.value == t ? oi(e, wr(e.value)) : oi(e, wr(t)), i == null && a != null && (e.defaultChecked = !!a), i != null && (e.checked = i && typeof i != "function" && typeof i != "symbol"), s != null && typeof s != "function" && typeof s != "symbol" && typeof s != "boolean" ? e.name = "" + wr(s) : e.removeAttribute("name");
	}
	function ai(e, t, n, r, i, a, o, s) {
		if (a != null && typeof a != "function" && typeof a != "symbol" && typeof a != "boolean" && (e.type = a), t != null || n != null) {
			if (!(a !== "submit" && a !== "reset" || t != null)) {
				ei(e);
				return;
			}
			n = n == null ? "" : "" + wr(n), t = t == null ? n : "" + wr(t), s || t === e.value || (e.value = t), e.defaultValue = t;
		}
		r ??= i, r = typeof r != "function" && typeof r != "symbol" && !!r, e.checked = s ? e.checked : !!r, e.defaultChecked = !!r, o != null && typeof o != "function" && typeof o != "symbol" && typeof o != "boolean" && (e.name = o), ei(e);
	}
	function oi(e, t) {
		e.defaultValue !== "" + t && (e.defaultValue = "" + t);
	}
	function si(e, t, n, r) {
		if (e = e.options, t) {
			t = {};
			for (var i = 0; i < n.length; i++) t["$" + n[i]] = !0;
			for (n = 0; n < e.length; n++) i = t.hasOwnProperty("$" + e[n].value), e[n].selected !== i && (e[n].selected = i), i && r && (e[n].defaultSelected = !0);
		} else {
			for (n = "" + wr(n), t = null, i = 0; i < e.length; i++) {
				if (e[i].value === n) {
					e[i].selected = !0, r && (e[i].defaultSelected = !0);
					return;
				}
				t !== null || e[i].disabled || (t = e[i]);
			}
			t !== null && (t.selected = !0);
		}
	}
	function ci(e, t, n) {
		t != null && ((t = "" + wr(t)) !== e.value && (e.value = t), n == null) ? e.defaultValue !== t && (e.defaultValue = t) : e.defaultValue = n == null ? "" : "" + wr(n);
	}
	function li(e, t, n, r) {
		if (t == null) {
			if (r != null) {
				if (n != null) throw Error(a(92));
				if (ge(r)) {
					if (1 < r.length) throw Error(a(93));
					r = r[0];
				}
				n = r;
			}
			t = n ??= "";
		}
		n = wr(t), e.defaultValue = n, (r = e.textContent) === n && r !== "" && r !== null && (e.value = r), ei(e);
	}
	function ui(e, t) {
		if (t) {
			var n = e.firstChild;
			if (n && n === e.lastChild && n.nodeType === 3) {
				n.nodeValue = t;
				return;
			}
		}
		e.textContent = t;
	}
	var di = new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));
	function fi(e, t, n) {
		var r = t.indexOf("--") === 0;
		n == null || typeof n == "boolean" || n === "" ? r ? e.setProperty(t, "") : t === "float" ? e.cssFloat = "" : e[t] = "" : r ? e.setProperty(t, n) : typeof n != "number" || n === 0 || di.has(t) ? t === "float" ? e.cssFloat = n : e[t] = ("" + n).trim() : e[t] = n + "px";
	}
	function pi(e, t, n) {
		if (t != null && typeof t != "object") throw Error(a(62));
		if (e = e.style, n != null) {
			for (var r in n) !n.hasOwnProperty(r) || t != null && t.hasOwnProperty(r) || (r.indexOf("--") === 0 ? e.setProperty(r, "") : r === "float" ? e.cssFloat = "" : e[r] = "", L = !0);
			for (var i in t) r = t[i], t.hasOwnProperty(i) && n[i] !== r && (fi(e, i, r), L = !0);
		} else for (var o in t) t.hasOwnProperty(o) && fi(e, o, t[o]);
	}
	function mi(e) {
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
	var hi = /* @__PURE__ */ new Map([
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
	]), gi = /^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;
	function _i(e) {
		return gi.test("" + e) ? "javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')" : e;
	}
	function vi() {}
	var yi = null;
	function bi(e) {
		return (e = e.target || e.srcElement || window).correspondingUseElement && (e = e.correspondingUseElement), e.nodeType === 3 ? e.parentNode : e;
	}
	var xi = null, Si = null;
	function Ci(e) {
		var t = sr(e);
		if (t && (e = t.stateNode)) {
			var n = e[wn] || null;
			switch (e = t.stateNode, t.type) {
				case "input":
					if (ii(e, n.value, n.defaultValue, n.defaultValue, n.checked, n.defaultChecked, n.type, n.name), t = n.name, n.type === "radio" && t != null) {
						for (n = e; n.parentNode;) n = n.parentNode;
						for (n = n.querySelectorAll("input[name=\"" + ri("" + t) + "\"][type=\"radio\"]"), t = 0; t < n.length; t++) {
							var r = n[t];
							if (r !== e && r.form === e.form) {
								var i = r[wn] || null;
								if (!i) throw Error(a(90));
								ii(r, i.value, i.defaultValue, i.defaultValue, i.checked, i.defaultChecked, i.type, i.name);
							}
						}
						for (t = 0; t < n.length; t++) (r = n[t]).form === e.form && ti(r);
					}
					break;
				case "textarea":
					ci(e, n.value, n.defaultValue);
					break;
				case "select": (t = n.value) != null && si(e, !!n.multiple, t, !1);
			}
		}
	}
	var wi = !1;
	function Ti(e, t, n) {
		if (wi) return e(t, n);
		wi = !0;
		try {
			return e(t);
		} finally {
			if (wi = !1, (xi !== null || Si !== null) && (l4(), xi && (t = xi, e = Si, Si = xi = null, Ci(t), e))) for (t = 0; t < e.length; t++) Ci(e[t]);
		}
	}
	function Ei(e, t) {
		var n = e.stateNode;
		if (n === null) return null;
		var r = n[wn] || null;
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
	var ea = typeof window < "u" && window.document !== void 0 && window.document.createElement !== void 0, ta = !1;
	if (ea) try {
		var na = {};
		Object.defineProperty(na, "passive", { get: function() {
			ta = !0;
		} }), window.addEventListener("test", na, na), window.removeEventListener("test", na, na);
	} catch {
		ta = !1;
	}
	var ra = null, ia = null, aa = null;
	function oa() {
		if (aa) return aa;
		var e, t = ia, n = t.length, r, i = "value" in ra ? ra.value : ra.textContent, a = i.length;
		for (e = 0; e < n && t[e] === i[e]; e++);
		var o = n - e;
		for (r = 1; r <= o && t[n - r] === i[a - r]; r++);
		return aa = i.slice(e, 1 < r ? 1 - r : void 0);
	}
	function sa(e) {
		var t = e.keyCode;
		return "charCode" in e ? (e = e.charCode) === 0 && t === 13 && (e = 13) : e = t, e === 10 && (e = 13), 32 <= e || e === 13 ? e : 0;
	}
	function ca() {
		return !0;
	}
	function la() {
		return !1;
	}
	function ua(e) {
		function t(t, n, r, i, a) {
			for (var o in this._reactName = t, this._targetInst = r, this.type = n, this.nativeEvent = i, this.target = a, this.currentTarget = null, e) e.hasOwnProperty(o) && (t = e[o], this[o] = t ? t(i) : i[o]);
			return this.isDefaultPrevented = (i.defaultPrevented == null ? !1 === i.returnValue : i.defaultPrevented) ? ca : la, this.isPropagationStopped = la, this;
		}
		return w(t.prototype, {
			preventDefault: function() {
				this.defaultPrevented = !0;
				var e = this.nativeEvent;
				e && (e.preventDefault ? e.preventDefault() : typeof e.returnValue != "unknown" && (e.returnValue = !1), this.isDefaultPrevented = ca);
			},
			stopPropagation: function() {
				var e = this.nativeEvent;
				e && (e.stopPropagation ? e.stopPropagation() : typeof e.cancelBubble != "unknown" && (e.cancelBubble = !0), this.isPropagationStopped = ca);
			},
			persist: function() {},
			isPersistent: ca
		}), t;
	}
	var da = {
		eventPhase: 0,
		bubbles: 0,
		cancelable: 0,
		timeStamp: function(e) {
			return e.timeStamp || Date.now();
		},
		defaultPrevented: 0,
		isTrusted: 0
	}, fa = ua(da), pa = w({}, da, {
		view: 0,
		detail: 0
	}), ma = ua(pa), ha, ga, _a, va = w({}, pa, {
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
		getModifierState: no,
		button: 0,
		buttons: 0,
		relatedTarget: function(e) {
			return e.relatedTarget === void 0 ? e.fromElement === e.srcElement ? e.toElement : e.fromElement : e.relatedTarget;
		},
		movementX: function(e) {
			return "movementX" in e ? e.movementX : (e !== _a && (_a && e.type === "mousemove" ? (ha = e.screenX - _a.screenX, ga = e.screenY - _a.screenY) : ga = ha = 0, _a = e), ha);
		},
		movementY: function(e) {
			return "movementY" in e ? e.movementY : ga;
		}
	}), ya = ua(va), ba = ua(w({}, va, { dataTransfer: 0 })), xa = ua(w({}, pa, { relatedTarget: 0 })), Sa = ua(w({}, da, {
		animationName: 0,
		elapsedTime: 0,
		pseudoElement: 0
	})), Ca = ua(w({}, da, { clipboardData: function(e) {
		return "clipboardData" in e ? e.clipboardData : window.clipboardData;
	} })), wa = ua(w({}, da, { data: 0 })), Ta = {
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
	}, Ea = {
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
	}, eo = {
		Alt: "altKey",
		Control: "ctrlKey",
		Meta: "metaKey",
		Shift: "shiftKey"
	};
	function to(e) {
		var t = this.nativeEvent;
		return t.getModifierState ? t.getModifierState(e) : (e = eo[e]) ? !!t[e] : !1;
	}
	function no() {
		return to;
	}
	var ro = ua(w({}, pa, {
		key: function(e) {
			if (e.key) {
				var t = Ta[e.key] || e.key;
				if (t !== "Unidentified") return t;
			}
			return e.type === "keypress" ? (e = sa(e)) === 13 ? "Enter" : String.fromCharCode(e) : e.type === "keydown" || e.type === "keyup" ? Ea[e.keyCode] || "Unidentified" : "";
		},
		code: 0,
		location: 0,
		ctrlKey: 0,
		shiftKey: 0,
		altKey: 0,
		metaKey: 0,
		repeat: 0,
		locale: 0,
		getModifierState: no,
		charCode: function(e) {
			return e.type === "keypress" ? sa(e) : 0;
		},
		keyCode: function(e) {
			return e.type === "keydown" || e.type === "keyup" ? e.keyCode : 0;
		},
		which: function(e) {
			return e.type === "keypress" ? sa(e) : e.type === "keydown" || e.type === "keyup" ? e.keyCode : 0;
		}
	})), io = ua(w({}, va, {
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
	})), ao = ua(w({}, da, { submitter: 0 })), oo = ua(w({}, pa, {
		touches: 0,
		targetTouches: 0,
		changedTouches: 0,
		altKey: 0,
		metaKey: 0,
		ctrlKey: 0,
		shiftKey: 0,
		getModifierState: no
	})), so = ua(w({}, da, {
		propertyName: 0,
		elapsedTime: 0,
		pseudoElement: 0
	})), co = ua(w({}, va, {
		deltaX: function(e) {
			return "deltaX" in e ? e.deltaX : "wheelDeltaX" in e ? -e.wheelDeltaX : 0;
		},
		deltaY: function(e) {
			return "deltaY" in e ? e.deltaY : "wheelDeltaY" in e ? -e.wheelDeltaY : "wheelDelta" in e ? -e.wheelDelta : 0;
		},
		deltaZ: 0,
		deltaMode: 0
	})), lo = ua(w({}, da, {
		newState: 0,
		oldState: 0,
		source: 0
	})), uo = [
		9,
		13,
		27,
		32
	], fo = ea && "CompositionEvent" in window, po = null;
	ea && "documentMode" in document && (po = document.documentMode);
	var mo = ea && "TextEvent" in window && !po, ho = ea && (!fo || po && 8 < po && 11 >= po), go = " ", _o = !1;
	function vo(e, t) {
		switch (e) {
			case "keyup": return uo.indexOf(t.keyCode) !== -1;
			case "keydown": return t.keyCode !== 229;
			case "keypress":
			case "mousedown":
			case "focusout": return !0;
			default: return !1;
		}
	}
	function yo(e) {
		return typeof (e = e.detail) == "object" && "data" in e ? e.data : null;
	}
	var bo = !1;
	function xo(e, t) {
		switch (e) {
			case "compositionend": return yo(t);
			case "keypress": return t.which === 32 ? (_o = !0, go) : null;
			case "textInput": return (e = t.data) === go && _o ? null : e;
			default: return null;
		}
	}
	function So(e, t) {
		if (bo) return e === "compositionend" || !fo && vo(e, t) ? (e = oa(), aa = ia = ra = null, bo = !1, e) : null;
		switch (e) {
			case "paste": return null;
			case "keypress":
				if (!(t.ctrlKey || t.altKey || t.metaKey) || t.ctrlKey && t.altKey) {
					if (t.char && 1 < t.char.length) return t.char;
					if (t.which) return String.fromCharCode(t.which);
				}
				return null;
			case "compositionend": return ho && t.locale !== "ko" ? null : t.data;
			default: return null;
		}
	}
	var Co = {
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
	function wo(e) {
		var t = e && e.nodeName && e.nodeName.toLowerCase();
		return t === "input" ? !!Co[e.type] : t === "textarea";
	}
	function To(e, t, n, r) {
		xi ? Si ? Si.push(r) : Si = [r] : xi = r, t = h6(t, "onChange"), 0 < t.length && (n = new fa("onChange", "change", null, n, r), e.push({
			event: n,
			listeners: t
		}));
	}
	var Eo = null, es = null;
	function ts(e) {
		c6(e, 0);
	}
	function ns(e) {
		if (ti(cr(e))) return e;
	}
	function rs(e, t) {
		if (e === "change") return t;
	}
	var is = !1;
	if (ea) {
		var as;
		if (ea) {
			var os = "oninput" in document;
			if (!os) {
				var ss = document.createElement("div");
				ss.setAttribute("oninput", "return;"), os = typeof ss.oninput == "function";
			}
			as = os;
		} else as = !1;
		is = as && (!document.documentMode || 9 < document.documentMode);
	}
	function cs() {
		Eo && (Eo.detachEvent("onpropertychange", ls), es = Eo = null);
	}
	function ls(e) {
		if (e.propertyName === "value" && ns(es)) {
			var t = [];
			To(t, es, e, bi(e)), Ti(ts, t);
		}
	}
	function us(e, t, n) {
		e === "focusin" ? (cs(), Eo = t, es = n, Eo.attachEvent("onpropertychange", ls)) : e === "focusout" && cs();
	}
	function ds(e) {
		if (e === "selectionchange" || e === "keyup" || e === "keydown") return ns(es);
	}
	function fs(e, t) {
		if (e === "click") return ns(t);
	}
	function ps(e, t) {
		if (e === "input" || e === "change") return ns(t);
	}
	var ms = typeof Object.is == "function" ? Object.is : function(e, t) {
		return e === t && (e !== 0 || 1 / e == 1 / t) || e !== e && t !== t;
	};
	function hs(e, t) {
		if (ms(e, t)) return !0;
		if (typeof e != "object" || !e || typeof t != "object" || !t) return !1;
		var n = Object.keys(e), r = Object.keys(t);
		if (n.length !== r.length) return !1;
		for (r = 0; r < n.length; r++) {
			var i = n[r];
			if (!lt.call(t, i) || !ms(e[i], t[i])) return !1;
		}
		return !0;
	}
	function gs(e) {
		if ((e ||= typeof document < "u" ? document : void 0) === void 0) return null;
		try {
			return e.activeElement || e.body;
		} catch {
			return e.body;
		}
	}
	function _s(e) {
		for (; e && e.firstChild;) e = e.firstChild;
		return e;
	}
	function vs(e, t) {
		var n = _s(e);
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
			n = _s(n);
		}
	}
	function ys(e, t) {
		return e && t ? e === t ? !0 : e && e.nodeType === 3 ? !1 : t && t.nodeType === 3 ? ys(e, t.parentNode) : "contains" in e ? e.contains(t) : e.compareDocumentPosition ? !!(e.compareDocumentPosition(t) & 16) : !1 : !1;
	}
	function bs(e) {
		e = e != null && e.ownerDocument != null && e.ownerDocument.defaultView != null ? e.ownerDocument.defaultView : window;
		for (var t = gs(e.document); t instanceof e.HTMLIFrameElement;) {
			try {
				var n = typeof t.contentWindow.location.href == "string";
			} catch {
				n = !1;
			}
			if (n) e = t.contentWindow;
			else break;
			t = gs(e.document);
		}
		return t;
	}
	function xs(e) {
		var t = e && e.nodeName && e.nodeName.toLowerCase();
		return t && (t === "input" && (e.type === "text" || e.type === "search" || e.type === "tel" || e.type === "url" || e.type === "password") || t === "textarea" || e.contentEditable === "true");
	}
	var Ss = ea && "documentMode" in document && 11 >= document.documentMode, Cs = null, ws = null, Ts = null, Es = !1;
	function ec(e, t, n) {
		var r = n.window === n ? n.document : n.nodeType === 9 ? n : n.ownerDocument;
		Es || Cs == null || Cs !== gs(r) || (r = Cs, "selectionStart" in r && xs(r) ? r = {
			start: r.selectionStart,
			end: r.selectionEnd
		} : (r = (r.ownerDocument && r.ownerDocument.defaultView || window).getSelection(), r = {
			anchorNode: r.anchorNode,
			anchorOffset: r.anchorOffset,
			focusNode: r.focusNode,
			focusOffset: r.focusOffset
		}), Ts && hs(Ts, r) || (Ts = r, r = h6(ws, "onSelect"), 0 < r.length && (t = new fa("onSelect", "select", null, t, n), e.push({
			event: t,
			listeners: r
		}), t.target = Cs)));
	}
	function tc(e, t) {
		var n = {};
		return n[e.toLowerCase()] = t.toLowerCase(), n["Webkit" + e] = "webkit" + t, n["Moz" + e] = "moz" + t, n;
	}
	var nc = {
		animationend: tc("Animation", "AnimationEnd"),
		animationiteration: tc("Animation", "AnimationIteration"),
		animationstart: tc("Animation", "AnimationStart"),
		transitionrun: tc("Transition", "TransitionRun"),
		transitionstart: tc("Transition", "TransitionStart"),
		transitioncancel: tc("Transition", "TransitionCancel"),
		transitionend: tc("Transition", "TransitionEnd")
	}, rc = {}, ic = {};
	ea && (ic = document.createElement("div").style, "AnimationEvent" in window || (delete nc.animationend.animation, delete nc.animationiteration.animation, delete nc.animationstart.animation), "TransitionEvent" in window || delete nc.transitionend.transition);
	function ac(e) {
		if (rc[e]) return rc[e];
		if (!nc[e]) return e;
		var t = nc[e], n;
		for (n in t) if (t.hasOwnProperty(n) && n in ic) return rc[e] = t[n];
		return e;
	}
	var oc = ac("animationend"), sc = ac("animationiteration"), cc = ac("animationstart"), lc = ac("transitionrun"), uc = ac("transitionstart"), dc = ac("transitioncancel"), fc = ac("transitionend"), pc = /* @__PURE__ */ new Map(), mc = "abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error fullscreenChange fullscreenError gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");
	mc.push("scrollEnd");
	function hc(e, t) {
		pc.set(e, t), mr(t, [e]);
	}
	var gc = 0;
	function _c(e, t) {
		if (e.name != null && e.name !== "auto") return e.name;
		if (t.autoName !== null) return t.autoName;
		e = _2.identifierPrefix;
		var n = gc++;
		return e = "_" + e + "t_" + n.toString(32) + "_", t.autoName = e;
	}
	function vc(e) {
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
	function yc(e, t) {
		return e = vc(e), (t = vc(t)) == null ? e === "auto" ? null : e : t === "auto" ? null : t;
	}
	var bc = typeof reportError == "function" ? reportError : function(e) {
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
	}, xc = [], Sc = 0, Cc = 0;
	function wc() {
		for (var e = Sc, t = Cc = Sc = 0; t < e;) {
			var n = xc[t];
			xc[t++] = null;
			var r = xc[t];
			xc[t++] = null;
			var i = xc[t];
			xc[t++] = null;
			var a = xc[t];
			if (xc[t++] = null, r !== null && i !== null) {
				var o = r.pending;
				o === null ? i.next = i : (i.next = o.next, o.next = i), r.pending = i;
			}
			a !== 0 && tl(n, i, a);
		}
	}
	function Tc(e, t, n, r) {
		xc[Sc++] = e, xc[Sc++] = t, xc[Sc++] = n, xc[Sc++] = r, Cc |= r, e.lanes |= r, (e = e.alternate) !== null && (e.lanes |= r);
	}
	function Ec(e, t, n, r) {
		return Tc(e, t, n, r), nl(e);
	}
	function el(e, t) {
		return Tc(e, null, null, t), nl(e);
	}
	function tl(e, t, n) {
		e.lanes |= n;
		var r = e.alternate;
		r !== null && (r.lanes |= n);
		for (var i = !1, a = e.return; a !== null;) a.childLanes |= n, (r = a.alternate) !== null && (r.childLanes |= n), a.tag === 22 && ((e = a.stateNode) === null || e._visibility & 1 || (i = !0)), e = a, a = a.return;
		return e.tag === 3 ? (a = e.stateNode, i && t !== null && (i = 31 - Tt(n), e = a.hiddenUpdates, (r = e[i]) === null ? e[i] = [t] : r.push(t), t.lane = n | 536870912), a) : null;
	}
	function nl(e) {
		if (50 < E2) throw E2 = 0, e4 = null, Error(a(185));
		for (var t = e.return; t !== null;) e = t, t = e.return;
		return e.tag === 3 ? e.stateNode : null;
	}
	var rl = {};
	function il(e, t, n, r) {
		this.tag = e, this.key = n, this.sibling = this.child = this.return = this.stateNode = this.type = this.elementType = null, this.index = 0, this.refCleanup = this.ref = null, this.pendingProps = t, this.dependencies = this.memoizedState = this.updateQueue = this.memoizedProps = null, this.mode = r, this.subtreeFlags = this.flags = 0, this.deletions = null, this.childLanes = this.lanes = 0, this.alternate = null;
	}
	function al(e, t, n, r) {
		return new il(e, t, n, r);
	}
	function ol(e) {
		return !(!(e = e.prototype) || !e.isReactComponent);
	}
	function sl(e, t) {
		var n = e.alternate;
		return n === null ? (n = al(e.tag, t, e.key, e.mode), n.elementType = e.elementType, n.type = e.type, n.stateNode = e.stateNode, n.alternate = e, e.alternate = n) : (n.pendingProps = t, n.type = e.type, n.flags = 0, n.subtreeFlags = 0, n.deletions = null), n.flags = e.flags & 0x47f00000, n.childLanes = e.childLanes, n.lanes = e.lanes, n.child = e.child, n.memoizedProps = e.memoizedProps, n.memoizedState = e.memoizedState, n.updateQueue = e.updateQueue, t = e.dependencies, n.dependencies = t === null ? null : {
			lanes: t.lanes,
			firstContext: t.firstContext
		}, n.sibling = e.sibling, n.index = e.index, n.ref = e.ref, n.refCleanup = e.refCleanup, n;
	}
	function cl(e, t) {
		e.flags &= 0x47f00002;
		var n = e.alternate;
		return n === null ? (e.childLanes = 0, e.lanes = t, e.child = null, e.subtreeFlags = 0, e.memoizedProps = null, e.memoizedState = null, e.updateQueue = null, e.dependencies = null, e.stateNode = null) : (e.childLanes = n.childLanes, e.lanes = n.lanes, e.child = n.child, e.subtreeFlags = 0, e.deletions = null, e.memoizedProps = n.memoizedProps, e.memoizedState = n.memoizedState, e.updateQueue = n.updateQueue, e.type = n.type, t = n.dependencies, e.dependencies = t === null ? null : {
			lanes: t.lanes,
			firstContext: t.firstContext
		}), e;
	}
	function ll(e, t, n, r, i, o) {
		var s = 0;
		if (typeof (r = e) == "function") ol(r) && (s = 1);
		else if (typeof r == "string") s = r5(e, n, Se.current) ? 26 : e === "html" || e === "head" || e === "body" ? 27 : 5;
		else e: switch (r) {
			case se: return e = al(31, n, t, i), e.elementType = se, e.lanes = o, e;
			case D: return ul(n.children, i, o, t);
			case te:
				s = 8, i |= 24;
				break;
			case O: return e = al(12, n, t, i | 2), e.elementType = O, e.lanes = o, e;
			case re: return e = al(13, n, t, i), e.elementType = re, e.lanes = o, e;
			case ie: return e = al(19, n, t, i), e.elementType = ie, e.lanes = o, e;
			case ce:
			case ue: return e = i | 32, e = al(30, n, t, e), e.elementType = ue, e.lanes = o, e.stateNode = {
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
					case ae:
						s = 14;
						break e;
					case oe:
						s = 16, r = null;
						break e;
				}
				s = 29, n = Error(a(130, e === null ? "null" : typeof e, "")), r = null;
		}
		return t = al(s, n, t, i), t.elementType = e, t.type = r, t.lanes = o, t;
	}
	function ul(e, t, n, r) {
		return e = al(7, e, r, t), e.lanes = n, e;
	}
	function dl(e, t, n) {
		return e = al(6, e, null, t), e.lanes = n, e;
	}
	function fl(e) {
		var t = al(18, null, null, 0);
		return t.stateNode = e, t;
	}
	function pl(e, t, n) {
		return t = al(4, e.children === null ? [] : e.children, e.key, t), t.lanes = n, t.stateNode = {
			containerInfo: e.containerInfo,
			pendingChildren: null,
			implementation: e.implementation
		}, t;
	}
	var ml = /* @__PURE__ */ new WeakMap();
	function hl(e, t) {
		if (typeof e == "object" && e) {
			var n = ml.get(e);
			return n === void 0 ? (t = {
				value: e,
				source: t,
				stack: P(t)
			}, ml.set(e, t), t) : n;
		}
		return {
			value: e,
			source: t,
			stack: P(t)
		};
	}
	var gl = [], _l = 0, vl = null, yl = 0, bl = [], xl = 0, Sl = null, Cl = 1, wl = "";
	function Tl(e, t) {
		gl[_l++] = yl, gl[_l++] = vl, vl = e, yl = t;
	}
	function El(e, t, n) {
		bl[xl++] = Cl, bl[xl++] = wl, bl[xl++] = Sl, Sl = e;
		var r = Cl;
		e = wl;
		var i = 32 - Tt(r) - 1;
		r &= ~(1 << i), n += 1;
		var a = 32 - Tt(t) + i;
		if (30 < a) {
			var o = i - i % 5;
			a = (r & (1 << o) - 1).toString(32), r >>= o, i -= o, Cl = 1 << 32 - Tt(t) + i | n << i | r, wl = a + e;
		} else Cl = 1 << a | n << i | r, wl = e;
	}
	function eu(e) {
		e.return !== null && (Tl(e, 1), El(e, 1, 0));
	}
	function tu(e) {
		for (; e === vl;) vl = gl[--_l], gl[_l] = null, yl = gl[--_l], gl[_l] = null;
		for (; e === Sl;) Sl = bl[--xl], bl[xl] = null, wl = bl[--xl], bl[xl] = null, Cl = bl[--xl], bl[xl] = null;
	}
	function nu(e, t) {
		bl[xl++] = Cl, bl[xl++] = wl, bl[xl++] = Sl, Cl = t.id, wl = t.overflow, Sl = e;
	}
	var ru = null, R = null, z = !1, iu = null, au = !1, ou = Error(a(519));
	function su(e) {
		throw pu(hl(Error(a(418, 1 < arguments.length && arguments[1] !== void 0 && arguments[1] ? "text" : "HTML", "")), e)), ou;
	}
	function cu(e) {
		var t = e.stateNode, n = e.type, r = e.memoizedProps;
		switch (t[Cn] = e, t[wn] = r, n) {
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
				Q("invalid", t), ai(t, r.value, r.defaultValue, r.checked, r.defaultChecked, r.type, r.name, !0);
				break;
			case "select":
				Q("invalid", t);
				break;
			case "textarea": Q("invalid", t), li(t, r.value, r.defaultValue, r.children);
		}
		typeof (n = r.children) != "string" && typeof n != "number" && typeof n != "bigint" || t.textContent === "" + n || !0 === r.suppressHydrationWarning || x6(t.textContent, n) ? (r.popover != null && (Q("beforetoggle", t), Q("toggle", t)), r.onScroll != null && Q("scroll", t), r.onScrollEnd != null && Q("scrollend", t), r.onClick != null && (t.onclick = vi), t = !0) : t = !1, t || su(e, !0);
	}
	function lu(e) {
		for (ru = e.return; ru;) switch (ru.tag) {
			case 5:
			case 31:
			case 13:
				au = !1;
				return;
			case 27:
			case 3:
				au = !0;
				return;
			default: ru = ru.return;
		}
	}
	function uu(e) {
		if (e !== ru) return !1;
		if (!z) return lu(e), z = !0, !1;
		var t = e.tag, n;
		if ((n = t !== 3 && t !== 27) && ((n = t === 5) && (n = e.type, n = n === "form" || n === "button" || sb(e.type, e.memoizedProps)), n = !n), n && R && su(e), lu(e), t === 13) {
			if (e = e.memoizedState, !(e = e === null ? null : e.dehydrated)) throw Error(a(317));
			R = ix(e);
		} else if (t === 31) {
			if (e = e.memoizedState, !(e = e === null ? null : e.dehydrated)) throw Error(a(317));
			R = ix(e);
		} else t === 27 ? (t = R, hb(e.type) ? (e = rx, rx = null, R = e) : R = t) : R = ru ? nx(e.stateNode.nextSibling) : null;
		return !0;
	}
	function du() {
		R = ru = null, z = !1;
	}
	function fu() {
		var e = iu;
		return e !== null && (u2 === null ? u2 = e : u2.push.apply(u2, e), iu = null), e;
	}
	function pu(e) {
		iu === null ? iu = [e] : iu.push(e);
	}
	var mu = be(null), hu = null, gu = null;
	function _u(e, t, n) {
		N(mu, t._currentValue), t._currentValue = n;
	}
	function vu(e) {
		e._currentValue = mu.current, xe(mu);
	}
	function yu(e, t, n) {
		for (; e !== null;) {
			var r = e.alternate;
			if ((e.childLanes & t) === t ? r !== null && (r.childLanes & t) !== t && (r.childLanes |= t) : (e.childLanes |= t, r !== null && (r.childLanes |= t)), e === n) break;
			e = e.return;
		}
	}
	function bu(e, t, n, r) {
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
						o.lanes |= n, (c = o.alternate) !== null && (c.lanes |= n), yu(o.return, n, e), r || (s = null);
						break e;
					}
					o = c.next;
				}
			} else if (i.tag === 18) {
				if ((s = i.return) === null) throw Error(a(341));
				s.lanes |= n, (o = s.alternate) !== null && (o.lanes |= n), yu(s, n, e), s = null;
			} else i.tag === 13 && i.memoizedState !== null && i.memoizedState.dehydrated === null ? (i.lanes |= n, (s = i.alternate) !== null && (s.lanes |= n), yu(i.return, n, e), s = i.child, s = s === null ? null : s.sibling) : s = i.child;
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
	function xu(e, t, n, r) {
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
					ms(i.pendingProps.value, s.value) || (e === null ? e = [c] : e.push(c));
				}
			} else if (i === Te.current) {
				if ((s = i.alternate) === null) throw Error(a(387));
				s.memoizedState.memoizedState !== i.memoizedState.memoizedState && (e === null ? e = [_5] : e.push(_5));
			}
			i = i.return;
		}
		return e !== null && bu(t, e, n, r), t.flags |= 262144, e !== null;
	}
	function Su(e) {
		for (e = e.firstContext; e !== null;) {
			if (!ms(e.context._currentValue, e.memoizedValue)) return !0;
			e = e.next;
		}
		return !1;
	}
	function Cu(e) {
		hu = e, gu = null, (e = e.dependencies) !== null && (e.firstContext = null);
	}
	function wu(e) {
		return Eu(hu, e);
	}
	function Tu(e, t) {
		return hu === null && Cu(e), Eu(e, t);
	}
	function Eu(e, t) {
		var n = t._currentValue;
		if (t = {
			context: t,
			memoizedValue: n,
			next: null
		}, gu === null) {
			if (e === null) throw Error(a(308));
			gu = t, e.dependencies = {
				lanes: 0,
				firstContext: t
			}, e.flags |= 524288;
		} else gu = gu.next = t;
		return n;
	}
	var ed = typeof AbortController < "u" ? AbortController : function() {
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
	}, td = t.unstable_scheduleCallback, nd = t.unstable_NormalPriority, rd = {
		$$typeof: A,
		Consumer: null,
		Provider: null,
		_currentValue: null,
		_currentValue2: null,
		_threadCount: 0
	};
	function id() {
		return {
			controller: new ed(),
			data: /* @__PURE__ */ new Map(),
			refCount: 0
		};
	}
	function ad(e) {
		e.refCount--, e.refCount === 0 && td(nd, function() {
			e.controller.abort();
		});
	}
	function od(e, t) {
		if (e.pendingLanes & 4194048) {
			var n = e.transitionTypes;
			for (n === null && (n = e.transitionTypes = []), e = 0; e < t.length; e++) {
				var r = t[e];
				n.indexOf(r) === -1 && n.push(r);
			}
		}
	}
	var sd = null, cd = null, ld = 0, ud = 0, dd = null;
	function fd(e, t) {
		if (cd === null) {
			var n = cd = [];
			ld = 0, ud = t6(), dd = {
				status: "pending",
				value: void 0,
				then: function(e) {
					n.push(e);
				}
			};
		}
		return ld++, t.then(pd, pd), t;
	}
	function pd() {
		if (--ld === 0 && (sd = null, cd !== null)) {
			dd !== null && (dd.status = "fulfilled");
			var e = cd;
			cd = null, ud = 0, dd = null;
			for (var t = 0; t < e.length; t++) (0, e[t])();
		}
	}
	function md(e, t) {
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
	var hd = j.S;
	j.S = function(e, t) {
		if (p2 = pt(), typeof t == "object" && t && typeof t.then == "function" && fd(e, t), sd !== null) for (var n = h3; n !== null;) od(n, sd), n = n.next;
		if ((n = e.types) !== null) {
			for (var r = h3; r !== null;) od(r, n), r = r.next;
			if (ud !== 0) {
				(r = sd) === null && (r = sd = []);
				for (var i = 0; i < n.length; i++) {
					var a = n[i];
					r.indexOf(a) === -1 && r.push(a);
				}
			}
		}
		hd !== null && hd(e, t);
	};
	var gd = be(null);
	function _d() {
		var e = gd.current;
		return e === null ? K.pooledCache : e;
	}
	function vd(e, t) {
		t === null ? N(gd, gd.current) : N(gd, t.pool);
	}
	function yd() {
		var e = _d();
		return e === null ? null : {
			parent: rd._currentValue,
			pool: e
		};
	}
	var bd = Error(a(460)), xd = Error(a(474)), Sd = Error(a(542)), Cd = { then: function() {} };
	function wd(e) {
		return (e = e.status) === "fulfilled" || e === "rejected";
	}
	function Td(e, t, n) {
		switch ((n = e[n]) === void 0 ? e.push(t) : n !== t && (t.then(vi, vi), t = n), t.status) {
			case "fulfilled": return t.value;
			case "rejected": throw e = t.reason, nf(e), e === void 0 && !("reason" in t) ? Error(a(600)) : e;
			default:
				if (typeof t.status == "string") t.then(vi, vi);
				else {
					if ((e = K) !== null && 100 < e.shellSuspendCounter) throw Error(a(482));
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
					case "rejected": throw e = t.reason, nf(e), e;
				}
				throw ef = t, bd;
		}
	}
	function Ed(e) {
		try {
			return (0, e._init)(e._payload);
		} catch (e) {
			throw typeof e == "object" && e && typeof e.then == "function" ? (ef = e, bd) : e;
		}
	}
	var ef = null;
	function tf() {
		if (ef === null) throw Error(a(459));
		var e = ef;
		return ef = null, e;
	}
	function nf(e) {
		if (e === bd || e === Sd) throw Error(a(483));
	}
	var rf = null, af = 0;
	function of(e) {
		var t = af;
		return af += 1, rf === null && (rf = []), Td(rf, e, t);
	}
	function sf(e, t) {
		t = t.props.ref, e.ref = t === void 0 ? null : t;
	}
	function cf(e, t) {
		throw t.$$typeof === T ? Error(a(525)) : (e = Object.prototype.toString.call(t), Error(a(31, e === "[object Object]" ? "object with keys {" + Object.keys(t).join(", ") + "}" : e)));
	}
	function lf(e) {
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
			return e = sl(e, t), e.index = 0, e.sibling = null, e;
		}
		function o(t, n, r) {
			return t.index = r, e ? (r = t.alternate) === null ? (t.flags |= 0x8000002, n) : (r = r.index) < n ? (t.flags |= 2, n) : r : (t.flags |= 1048576, n);
		}
		function s(t) {
			return e && t.alternate === null && (t.flags |= 0x8000002), t;
		}
		function c(e, t, n, r) {
			return t === null || t.tag !== 6 ? (t = dl(n, e.mode, r), t.return = e, t) : (t = i(t, n), t.return = e, t);
		}
		function l(e, t, n, r) {
			var a = n.type;
			return a === D ? (e = d(e, t, n.props.children, r, n.key), sf(e, n), e) : t !== null && (t.elementType === a || typeof a == "object" && a && a.$$typeof === oe && Ed(a) === t.type) ? (t = i(t, n.props), sf(t, n), t.return = e, t) : (t = ll(n.type, n.key, n.props, null, e.mode, r), sf(t, n), t.return = e, t);
		}
		function u(e, t, n, r) {
			return t === null || t.tag !== 4 || t.stateNode.containerInfo !== n.containerInfo || t.stateNode.implementation !== n.implementation ? (t = pl(n, e.mode, r), t.return = e, t) : (t = i(t, n.children || []), t.return = e, t);
		}
		function d(e, t, n, r, a) {
			return t === null || t.tag !== 7 ? (t = ul(n, e.mode, r, a), t.return = e, t) : (t = i(t, n), t.return = e, t);
		}
		function f(e, t, n) {
			if (typeof t == "string" && t !== "" || typeof t == "number" || typeof t == "bigint") return t = dl("" + t, e.mode, n), t.return = e, t;
			if (typeof t == "object" && t) {
				switch (t.$$typeof) {
					case E: return n = ll(t.type, t.key, t.props, null, e.mode, n), sf(n, t), n.return = e, n;
					case ee: return t = pl(t, e.mode, n), t.return = e, t;
					case oe: return t = Ed(t), f(e, t, n);
				}
				if (ge(t) || pe(t)) return t = ul(t, e.mode, n, null), t.return = e, t;
				if (typeof t.then == "function") return f(e, of(t), n);
				if (t.$$typeof === A) return f(e, Tu(e, t), n);
				cf(e, t);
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
					case oe: return n = Ed(n), p(e, t, n, r);
				}
				if (ge(n) || pe(n)) return i === null ? d(e, t, n, r, null) : null;
				if (typeof n.then == "function") return p(e, t, of(n), r);
				if (n.$$typeof === A) return p(e, t, Tu(e, n), r);
				cf(e, n);
			}
			return null;
		}
		function m(e, t, n, r, i) {
			if (typeof r == "string" && r !== "" || typeof r == "number" || typeof r == "bigint") return e = e.get(n) || null, c(t, e, "" + r, i);
			if (typeof r == "object" && r) {
				switch (r.$$typeof) {
					case E: return e = e.get(r.key === null ? n : r.key) || null, l(t, e, r, i);
					case ee: return e = e.get(r.key === null ? n : r.key) || null, u(t, e, r, i);
					case oe: return r = Ed(r), m(e, t, n, r, i);
				}
				if (ge(r) || pe(r)) return e = e.get(n) || null, d(t, e, r, i, null);
				if (typeof r.then == "function") return m(e, t, n, of(r), i);
				if (r.$$typeof === A) return m(e, t, n, Tu(t, r), i);
				cf(t, r);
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
			if (h === s.length) return n(i, d), z && Tl(i, h), l;
			if (d === null) {
				for (; h < s.length; h++) (d = f(i, s[h], c)) !== null && (a = o(d, a, h), u === null ? l = d : u.sibling = d, u = d);
				return z && Tl(i, h), l;
			}
			for (d = r(d); h < s.length; h++) (g = m(d, i, h, s[h], c)) !== null && (e && (_ = g.alternate) !== null && d.delete(_.key === null ? h : _.key), a = o(g, a, h), u === null ? l = g : u.sibling = g, u = g);
			return e && d.forEach(function(e) {
				return t(i, e);
			}), z && Tl(i, h), l;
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
			if (v.done) return n(i, h), z && Tl(i, g), u;
			if (h === null) {
				for (; !v.done; g++, v = c.next()) (v = f(i, v.value, l)) !== null && (s = o(v, s, g), d === null ? u = v : d.sibling = v, d = v);
				return z && Tl(i, g), u;
			}
			for (h = r(h); !v.done; g++, v = c.next()) (v = m(h, i, g, v.value, l)) !== null && (e && (_ = v.alternate) !== null && h.delete(_.key === null ? g : _.key), s = o(v, s, g), d === null ? u = v : d.sibling = v, d = v);
			return e && h.forEach(function(e) {
				return t(i, e);
			}), z && Tl(i, g), u;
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
											n(e, r.sibling), c = i(r, o.props.children), sf(c, o), c.return = e, e = c;
											break e;
										}
									} else if (r.elementType === l || typeof l == "object" && l && l.$$typeof === oe && Ed(l) === r.type) {
										n(e, r.sibling), c = i(r, o.props), sf(c, o), c.return = e, e = c;
										break e;
									}
									n(e, r);
									break;
								}
								t(e, r), r = r.sibling;
							}
							o.type === D ? (c = ul(o.props.children, e.mode, c, o.key), sf(c, o), c.return = e, e = c) : (c = ll(o.type, o.key, o.props, null, e.mode, c), sf(c, o), c.return = e, e = c);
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
							c = pl(o, e.mode, c), c.return = e, e = c;
						}
						return s(e);
					case oe: return o = Ed(o), _(e, r, o, c);
				}
				if (ge(o)) return h(e, r, o, c);
				if (pe(o)) {
					if (typeof (l = pe(o)) != "function") throw Error(a(150));
					return o = l.call(o), g(e, r, o, c);
				}
				if (typeof o.then == "function") return _(e, r, of(o), c);
				if (o.$$typeof === A) return _(e, r, Tu(e, o), c);
				cf(e, o);
			}
			return typeof o == "string" && o !== "" || typeof o == "number" || typeof o == "bigint" ? (o = "" + o, r !== null && r.tag === 6 ? (n(e, r.sibling), c = i(r, o), c.return = e, e = c) : (n(e, r), c = dl(o, e.mode, c), c.return = e, e = c), s(e)) : n(e, r);
		}
		return function(e, t, n, r) {
			try {
				af = 0;
				var i = _(e, t, n, r);
				return rf = null, i;
			} catch (t) {
				if (t === bd || t === Sd) throw t;
				var a = al(29, t, null, e.mode);
				return a.lanes = r, a.return = e, a;
			}
		};
	}
	var uf = lf(!0), df = lf(!1), ff = !1;
	function pf(e) {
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
	function mf(e, t) {
		e = e.updateQueue, t.updateQueue === e && (t.updateQueue = {
			baseState: e.baseState,
			firstBaseUpdate: e.firstBaseUpdate,
			lastBaseUpdate: e.lastBaseUpdate,
			shared: e.shared,
			callbacks: null
		});
	}
	function hf(e) {
		return {
			lane: e,
			tag: 0,
			payload: null,
			callback: null,
			next: null
		};
	}
	function gf(e, t, n) {
		var r = e.updateQueue;
		if (r === null) return null;
		if (r = r.shared, G & 2) {
			var i = r.pending;
			return i === null ? t.next = t : (t.next = i.next, i.next = t), r.pending = t, t = nl(e), tl(e, null, n), t;
		}
		return Tc(e, r, t, n), nl(e);
	}
	function _f(e, t, n) {
		if ((t = t.updateQueue) !== null && (t = t.shared, n & 4194048)) {
			var r = t.lanes;
			r &= e.pendingLanes, n |= r, t.lanes = n, hn(e, n);
		}
	}
	function vf(e, t) {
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
	var yf = !1;
	function bf() {
		if (yf) {
			var e = dd;
			if (e !== null) throw e;
		}
	}
	function xf(e, t, n, r) {
		yf = !1;
		var i = e.updateQueue;
		ff = !1;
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
				if (p ? (J & f) === f : (r & f) === f) {
					f !== 0 && f === ud && (yf = !0), u !== null && (u = u.next = {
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
							case 2: ff = !0;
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
			u === null && (c = d), i.baseState = c, i.firstBaseUpdate = l, i.lastBaseUpdate = u, a === null && (i.shared.lanes = 0), i2 |= o, e.lanes = o, e.memoizedState = d;
		}
	}
	function Sf(e, t) {
		if (typeof e != "function") throw Error(a(191, e));
		e.call(t);
	}
	function Cf(e, t) {
		var n = e.callbacks;
		if (n !== null) for (e.callbacks = null, e = 0; e < n.length; e++) Sf(n[e], t);
	}
	var wf = be(null), Tf = be(0);
	function Ef(e, t) {
		e = n2, N(Tf, e), N(wf, t), n2 = e | t.baseLanes;
	}
	function ep() {
		N(Tf, n2), N(wf, wf.current);
	}
	function tp() {
		n2 = Tf.current, xe(wf), xe(Tf);
	}
	var np = be(null), rp = null;
	function ip(e) {
		var t = e.alternate;
		N(lp, lp.current & 1), N(np, e), rp === null && (t === null || wf.current !== null || t.memoizedState !== null) && (rp = e);
	}
	function ap(e) {
		N(lp, lp.current), N(np, e), rp === null && (rp = e);
	}
	function op(e) {
		e.tag === 22 ? (N(lp, lp.current), N(np, e), rp === null && (rp = e)) : sp();
	}
	function sp() {
		N(lp, lp.current), N(np, np.current);
	}
	function cp(e) {
		xe(np), rp === e && (rp = null), xe(lp);
	}
	var lp = be(0);
	function up(e, t) {
		N(np, np.current), N(lp, t);
	}
	function dp(e) {
		xe(lp), xe(np), rp === e && (rp = null);
	}
	function fp(e) {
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
	var pp = 0, B = null, V = null, mp = null, hp = !1, gp = !1, _p = !1, vp = 0, yp = 0, bp = null, xp = 0;
	function Sp() {
		throw Error(a(321));
	}
	function Cp(e, t) {
		if (t === null) return !1;
		for (var n = 0; n < t.length && n < e.length; n++) if (!ms(e[n], t[n])) return !1;
		return !0;
	}
	function wp(e, t, n, r, i, a) {
		return pp = a, B = t, t.memoizedState = null, t.updateQueue = null, t.lanes = 0, j.H = e === null || e.memoizedState === null ? mg : hg, _p = !1, a = n(r, i), _p = !1, gp && (a = Ep(t, n, r, i)), Tp(e), a;
	}
	function Tp(e) {
		j.H = pg;
		var t = V !== null && V.next !== null;
		if (pp = 0, mp = V = B = null, hp = !1, yp = 0, bp = null, t) throw Error(a(300));
		e === null || a_ || (e = e.dependencies) !== null && Su(e) && (a_ = !0);
	}
	function Ep(e, t, n, r) {
		B = e;
		var i = 0;
		do {
			if (gp && (bp = null), yp = 0, gp = !1, 25 <= i) throw Error(a(301));
			if (i += 1, mp = V = null, e.updateQueue != null) {
				var o = e.updateQueue;
				o.lastEffect = null, o.events = null, o.stores = null, o.memoCache != null && (o.memoCache.index = 0);
			}
			j.H = gg, o = t(n, r);
		} while (gp);
		return o;
	}
	function em() {
		var e = j.H, t = e.useState()[0];
		return t = typeof t.then == "function" ? sm(t) : t, e = e.useState()[0], (V === null ? null : V.memoizedState) !== e && (B.flags |= 1024), t;
	}
	function tm() {
		var e = vp !== 0;
		return vp = 0, e;
	}
	function nm(e, t, n) {
		t.updateQueue = e.updateQueue, t.flags &= -2053, e.lanes &= ~n;
	}
	function rm(e) {
		if (hp) {
			for (e = e.memoizedState; e !== null;) {
				var t = e.queue;
				t !== null && (t.pending = null), e = e.next;
			}
			hp = !1;
		}
		pp = 0, mp = V = B = null, gp = !1, yp = vp = 0, bp = null;
	}
	function im() {
		var e = {
			memoizedState: null,
			baseState: null,
			baseQueue: null,
			queue: null,
			next: null
		};
		return mp === null ? B.memoizedState = mp = e : mp = mp.next = e, mp;
	}
	function am() {
		if (V === null) {
			var e = B.alternate;
			e = e === null ? null : e.memoizedState;
		} else e = V.next;
		var t = mp === null ? B.memoizedState : mp.next;
		if (t !== null) mp = t, V = e;
		else {
			if (e === null) throw B.alternate === null ? Error(a(467)) : Error(a(310));
			V = e, e = {
				memoizedState: V.memoizedState,
				baseState: V.baseState,
				baseQueue: V.baseQueue,
				queue: V.queue,
				next: null
			}, mp === null ? B.memoizedState = mp = e : mp = mp.next = e;
		}
		return mp;
	}
	function om() {
		return {
			lastEffect: null,
			events: null,
			stores: null,
			memoCache: null
		};
	}
	function sm(e) {
		var t = yp;
		return yp += 1, bp === null && (bp = []), e = Td(bp, e, t), t = B, (mp === null ? t.memoizedState : mp.next) === null && (t = t.alternate, j.H = t === null || t.memoizedState === null ? mg : hg), e;
	}
	function cm(e) {
		if (typeof e == "object" && e) {
			if (typeof e.then == "function") return sm(e);
			if (e.$$typeof === de) return;
			if (e.$$typeof === A) return wu(e);
		}
		throw Error(a(438, String(e)));
	}
	function lm(e) {
		var t = null, n = B.updateQueue;
		if (n !== null && (t = n.memoCache), t == null) {
			var r = B.alternate;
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
		}, n === null && (n = om(), B.updateQueue = n), n.memoCache = t, (n = t.data[t.index]) === void 0) for (n = t.data[t.index] = Array(e), r = 0; r < e; r++) n[r] = le;
		return t.index++, n;
	}
	function um(e, t) {
		return typeof t == "function" ? t(e) : t;
	}
	function dm(e) {
		return fm(am(), V, e);
	}
	function fm(e, t, n) {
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
				if (f === u.lane ? (pp & f) === f : (J & f) === f) {
					var p = u.revertLane;
					if (p === 0) l !== null && (l = l.next = {
						lane: 0,
						revertLane: 0,
						gesture: null,
						action: u.action,
						hasEagerState: u.hasEagerState,
						eagerState: u.eagerState,
						next: null
					}), f === ud && (d = !0);
					else if ((pp & p) === p) {
						u = u.next, p === ud && (d = !0);
						continue;
					} else f = {
						lane: 0,
						revertLane: u.revertLane,
						gesture: null,
						action: u.action,
						hasEagerState: u.hasEagerState,
						eagerState: u.eagerState,
						next: null
					}, l === null ? (c = l = f, s = o) : l = l.next = f, B.lanes |= p, i2 |= p;
					f = u.action, _p && n(o, f), o = u.hasEagerState ? u.eagerState : n(o, f);
				} else p = {
					lane: f,
					revertLane: u.revertLane,
					gesture: u.gesture,
					action: u.action,
					hasEagerState: u.hasEagerState,
					eagerState: u.eagerState,
					next: null
				}, l === null ? (c = l = p, s = o) : l = l.next = p, B.lanes |= f, i2 |= f;
				u = u.next;
			} while (u !== null && u !== t);
			if (l === null ? s = o : l.next = c, !ms(o, e.memoizedState) && (a_ = !0, d && (n = dd) !== null)) throw n;
			e.memoizedState = o, e.baseState = s, e.baseQueue = l, r.lastRenderedState = o;
		}
		return i === null && (r.lanes = 0), [e.memoizedState, r.dispatch];
	}
	function pm(e) {
		var t = am(), n = t.queue;
		if (n === null) throw Error(a(311));
		n.lastRenderedReducer = e;
		var r = n.dispatch, i = n.pending, o = t.memoizedState;
		if (i !== null) {
			n.pending = null;
			var s = i = i.next;
			do
				o = e(o, s.action), s = s.next;
			while (s !== i);
			ms(o, t.memoizedState) || (a_ = !0), t.memoizedState = o, t.baseQueue === null && (t.baseState = o), n.lastRenderedState = o;
		}
		return [o, r];
	}
	function mm(e, t, n) {
		var r = B, i = am(), o = z;
		if (o) {
			if (n === void 0) throw Error(a(407));
			n = n();
		} else n = t();
		var s = !ms((V || i).memoizedState, n);
		if (s && (i.memoizedState = n, a_ = !0), i = i.queue, fh(_m.bind(null, r, i, e), [e]), e = i.getSnapshot !== t || s || mp !== null && !!(mp.memoizedState.tag & 1), sh(e ? 9 : 8, { destroy: void 0 }, gm.bind(null, r, i, n, t), null), e) {
			if (r.flags |= 2048, K === null) throw Error(a(349));
			o || pp & 127 || hm(r, t, n);
		}
		return n;
	}
	function hm(e, t, n) {
		e.flags |= 16384, e = {
			getSnapshot: t,
			value: n
		}, (t = B.updateQueue) === null ? (t = om(), B.updateQueue = t, t.stores = [e]) : (n = t.stores) === null ? t.stores = [e] : n.push(e);
	}
	function gm(e, t, n, r) {
		t.value = n, t.getSnapshot = r, vm(t) && ym(e);
	}
	function _m(e, t, n) {
		return n(function() {
			vm(t) && ym(e);
		});
	}
	function vm(e) {
		var t = e.getSnapshot;
		e = e.value;
		try {
			var n = t();
			return !ms(e, n);
		} catch {
			return !0;
		}
	}
	function ym(e) {
		var t = el(e, 2);
		t !== null && i4(t, e, 2);
	}
	function bm(e) {
		var t = im();
		if (typeof e == "function") {
			var n = e;
			if (e = n(), _p) {
				wt(!0);
				try {
					n();
				} finally {
					wt(!1);
				}
			}
		}
		return t.memoizedState = t.baseState = e, t.queue = {
			pending: null,
			lanes: 0,
			dispatch: null,
			lastRenderedReducer: um,
			lastRenderedState: e
		}, t;
	}
	function xm(e, t, n, r) {
		return e.baseState = n, fm(e, V, typeof r == "function" ? r : um);
	}
	function Sm(e, t, n, r, i) {
		if (ug(e)) throw Error(a(485));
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
			j.T === null ? o.isTransition = !1 : n(!0), r(o), (n = t.pending) === null ? (o.next = t.pending = o, Cm(t, o)) : (o.next = n.next, t.pending = n.next = o);
		}
	}
	function Cm(e, t) {
		var n = t.action, r = t.payload, i = e.state;
		if (t.isTransition) {
			var a = j.T, o = {};
			o.types = a === null ? null : a.types, j.T = o;
			try {
				var s = n(i, r), c = j.S;
				c !== null && c(o, s), wm(e, t, s);
			} catch (n) {
				Em(e, t, n);
			} finally {
				a !== null && o.types !== null && (a.types = o.types), j.T = a;
			}
		} else try {
			a = n(i, r), wm(e, t, a);
		} catch (n) {
			Em(e, t, n);
		}
	}
	function wm(e, t, n) {
		typeof n == "object" && n && typeof n.then == "function" ? n.then(function(n) {
			Tm(e, t, n);
		}, function(n) {
			return Em(e, t, n);
		}) : Tm(e, t, n);
	}
	function Tm(e, t, n) {
		t.status = "fulfilled", t.value = n, eh(t), e.state = n, (t = e.pending) !== null && ((n = t.next) === t ? e.pending = null : (n = n.next, t.next = n, Cm(e, n)));
	}
	function Em(e, t, n) {
		var r = e.pending;
		if (e.pending = null, r !== null) {
			r = r.next;
			do
				t.status = "rejected", t.reason = n, eh(t), t = t.next;
			while (t !== r);
		}
		e.action = null;
	}
	function eh(e) {
		e = e.listeners;
		for (var t = 0; t < e.length; t++) (0, e[t])();
	}
	function th(e, t) {
		return t;
	}
	function nh(e, t) {
		if (z) {
			var n = K.formState;
			if (n !== null) {
				e: {
					var r = B;
					if (z) {
						if (R) {
							t: {
								for (var i = R, a = au; i.nodeType !== 8;) if (!a || (i = nx(i.nextSibling)) === null) {
									i = null;
									break t;
								}
								a = i.data, i = a === "F!" || a === "F" ? i : null;
							}
							if (i) {
								R = nx(i.nextSibling), r = i.data === "F!";
								break e;
							}
						}
						su(r);
					}
					r = !1;
				}
				r && (t = n[0]);
			}
		}
		return n = im(), n.memoizedState = n.baseState = t, r = {
			pending: null,
			lanes: 0,
			dispatch: null,
			lastRenderedReducer: th,
			lastRenderedState: t
		}, n.queue = r, n = sg.bind(null, B, r), r.dispatch = n, r = bm(!1), a = lg.bind(null, B, !1, r.queue), r = im(), i = {
			state: t,
			dispatch: null,
			action: e,
			pending: null
		}, r.queue = i, n = Sm.bind(null, B, i, a, n), i.dispatch = n, r.memoizedState = e, [
			t,
			n,
			!1
		];
	}
	function rh(e) {
		return ih(am(), V, e);
	}
	function ih(e, t, n) {
		if (t = fm(e, t, th)[0], e = dm(um)[0], typeof t == "object" && t && typeof t.then == "function") try {
			var r = sm(t);
		} catch (e) {
			throw e === bd ? Sd : e;
		}
		else r = t;
		t = am();
		var i = t.queue, a = i.dispatch;
		return n !== t.memoizedState && (B.flags |= 2048, sh(9, { destroy: void 0 }, ah.bind(null, i, n), null)), [
			r,
			a,
			e
		];
	}
	function ah(e, t) {
		e.action = t;
	}
	function oh(e) {
		var t = am(), n = V;
		if (n !== null) return ih(t, n, e);
		am(), t = t.memoizedState, n = am();
		var r = n.queue.dispatch;
		return n.memoizedState = e, [
			t,
			r,
			!1
		];
	}
	function sh(e, t, n, r) {
		return e = {
			tag: e,
			create: n,
			deps: r,
			inst: t,
			next: null
		}, (t = B.updateQueue) === null && (t = om(), B.updateQueue = t), (n = t.lastEffect) === null ? t.lastEffect = e.next = e : (r = n.next, n.next = e, e.next = r, t.lastEffect = e), e;
	}
	function ch() {
		return am().memoizedState;
	}
	function lh(e, t, n, r) {
		var i = im();
		B.flags |= e, i.memoizedState = sh(1 | t, { destroy: void 0 }, n, r === void 0 ? null : r);
	}
	function uh(e, t, n, r) {
		var i = am();
		r = r === void 0 ? null : r;
		var a = i.memoizedState.inst;
		V !== null && r !== null && Cp(r, V.memoizedState.deps) ? i.memoizedState = sh(t, a, n, r) : (B.flags |= e, i.memoizedState = sh(1 | t, a, n, r));
	}
	function dh(e, t) {
		lh(8390656, 8, e, t);
	}
	function fh(e, t) {
		uh(2048, 8, e, t);
	}
	function ph(e) {
		B.flags |= 4;
		var t = B.updateQueue;
		if (t === null) t = om(), B.updateQueue = t, t.events = [e];
		else {
			var n = t.events;
			n === null ? t.events = [e] : n.push(e);
		}
	}
	function mh(e) {
		var t = am().memoizedState;
		return ph({
			ref: t,
			nextImpl: e
		}), function() {
			if (G & 2) throw Error(a(440));
			return t.impl.apply(void 0, arguments);
		};
	}
	function hh(e, t) {
		return uh(4, 2, e, t);
	}
	function gh(e, t) {
		return uh(4, 4, e, t);
	}
	function _h(e, t) {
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
	function vh(e, t, n) {
		n = n == null ? null : n.concat([e]), uh(4, 4, _h.bind(null, t, e), n);
	}
	function yh() {}
	function bh(e, t) {
		var n = am();
		t = t === void 0 ? null : t;
		var r = n.memoizedState;
		return t !== null && Cp(t, r[1]) ? r[0] : (n.memoizedState = [e, t], e);
	}
	function xh(e, t) {
		var n = am();
		t = t === void 0 ? null : t;
		var r = n.memoizedState;
		if (t !== null && Cp(t, r[1])) return r[0];
		if (r = e(), _p) {
			wt(!0);
			try {
				e();
			} finally {
				wt(!1);
			}
		}
		return n.memoizedState = [r, t], r;
	}
	function Sh(e, t, n) {
		return n === void 0 || pp & 0x40000000 && !(J & 261930) ? e.memoizedState = t : (e.memoizedState = n, e = n4(), B.lanes |= e, i2 |= e, n);
	}
	function Ch(e, t, n, r) {
		return ms(n, t) ? n : wf.current === null ? !(pp & 106) || pp & 0x40000000 && !(J & 261930) ? (a_ = !0, e.memoizedState = n) : (e = n4(), B.lanes |= e, i2 |= e, t) : (e = Sh(e, n, r), ms(e, t) || (a_ = !0), e);
	}
	function wh(e, t, n, r, i) {
		var a = M.p;
		M.p = a !== 0 && 8 > a ? a : 8;
		var o = j.T, s = {};
		s.types = o === null ? null : o.types, j.T = s, lg(e, !1, t, n);
		try {
			var c = i(), l = j.S;
			l !== null && l(s, c), typeof c == "object" && c && typeof c.then == "function" ? cg(e, t, md(c, r), t4(e)) : cg(e, t, r, t4(e));
		} catch (n) {
			cg(e, t, {
				then: function() {},
				status: "rejected",
				reason: n
			}, t4());
		} finally {
			M.p = a, o !== null && s.types !== null && (o.types = s.types), j.T = o;
		}
	}
	function Th() {}
	function Eh(e, t, n, r) {
		if (e.tag !== 5) throw Error(a(476));
		wh(e, eg(e).queue, t, _e, n === null ? Th : function() {
			return tg(e), n(r);
		});
	}
	function eg(e) {
		var t = e.memoizedState;
		if (t !== null) return t;
		t = {
			memoizedState: _e,
			baseState: _e,
			baseQueue: null,
			queue: {
				pending: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: um,
				lastRenderedState: _e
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
				lastRenderedReducer: um,
				lastRenderedState: n
			},
			next: null
		}, e.memoizedState = t, (e = e.alternate) !== null && (e.memoizedState = t), t;
	}
	function tg(e) {
		var t = eg(e);
		t.next === null && (t = e.alternate.memoizedState), cg(e, t.next.queue, {}, t4());
	}
	function ng() {
		return wu(_5);
	}
	function rg() {
		return am().memoizedState;
	}
	function ig() {
		return am().memoizedState;
	}
	function ag(e) {
		for (var t = e.return; t !== null;) {
			switch (t.tag) {
				case 24:
				case 3:
					var n = t4();
					e = hf(n);
					var r = gf(t, e, n);
					r !== null && (i4(r, t, n), _f(r, t, n)), t = { cache: id() }, e.payload = t;
					return;
			}
			t = t.return;
		}
	}
	function og(e, t, n) {
		var r = t4();
		n = {
			lane: r,
			revertLane: 0,
			gesture: null,
			action: n,
			hasEagerState: !1,
			eagerState: null,
			next: null
		}, ug(e) ? dg(t, n) : (n = Ec(e, t, n, r)) !== null && (i4(n, e, r), fg(n, t, r));
	}
	function sg(e, t, n) {
		cg(e, t, n, t4());
	}
	function cg(e, t, n, r) {
		var i = {
			lane: r,
			revertLane: 0,
			gesture: null,
			action: n,
			hasEagerState: !1,
			eagerState: null,
			next: null
		};
		if (ug(e)) dg(t, i);
		else {
			var a = e.alternate;
			if (e.lanes === 0 && (a === null || a.lanes === 0) && (a = t.lastRenderedReducer) !== null) try {
				var o = t.lastRenderedState, s = a(o, n);
				if (i.hasEagerState = !0, i.eagerState = s, ms(s, o)) return Tc(e, t, i, 0), K === null && wc(), !1;
			} catch {}
			if ((n = Ec(e, t, i, r)) !== null) return i4(n, e, r), fg(n, t, r), !0;
		}
		return !1;
	}
	function lg(e, t, n, r) {
		if (r = {
			lane: 2,
			revertLane: t6(),
			gesture: null,
			action: r,
			hasEagerState: !1,
			eagerState: null,
			next: null
		}, ug(e)) {
			if (t) throw Error(a(479));
		} else (t = Ec(e, n, r, 2)) !== null && i4(t, e, 2);
	}
	function ug(e) {
		var t = e.alternate;
		return e === B || t !== null && t === B;
	}
	function dg(e, t) {
		gp = hp = !0;
		var n = e.pending;
		n === null ? t.next = t : (t.next = n.next, n.next = t), e.pending = t;
	}
	function fg(e, t, n) {
		if (n & 4194048) {
			var r = t.lanes;
			r &= e.pendingLanes, n |= r, t.lanes = n, hn(e, n);
		}
	}
	var pg = {
		readContext: wu,
		use: cm,
		useCallback: Sp,
		useContext: Sp,
		useEffect: Sp,
		useImperativeHandle: Sp,
		useLayoutEffect: Sp,
		useInsertionEffect: Sp,
		useMemo: Sp,
		useReducer: Sp,
		useRef: Sp,
		useState: Sp,
		useDebugValue: Sp,
		useDeferredValue: Sp,
		useTransition: Sp,
		useSyncExternalStore: Sp,
		useId: Sp,
		useHostTransitionStatus: Sp,
		useFormState: Sp,
		useActionState: Sp,
		useOptimistic: Sp,
		useMemoCache: Sp,
		useCacheRefresh: Sp,
		useEffectEvent: Sp
	}, mg = {
		readContext: wu,
		use: cm,
		useCallback: function(e, t) {
			return im().memoizedState = [e, t === void 0 ? null : t], e;
		},
		useContext: wu,
		useEffect: dh,
		useImperativeHandle: function(e, t, n) {
			n = n == null ? null : n.concat([e]), lh(4194308, 4, _h.bind(null, t, e), n);
		},
		useLayoutEffect: function(e, t) {
			return lh(4194308, 4, e, t);
		},
		useInsertionEffect: function(e, t) {
			lh(4, 2, e, t);
		},
		useMemo: function(e, t) {
			var n = im();
			t = t === void 0 ? null : t;
			var r = e();
			if (_p) {
				wt(!0);
				try {
					e();
				} finally {
					wt(!1);
				}
			}
			return n.memoizedState = [r, t], r;
		},
		useReducer: function(e, t, n) {
			var r = im();
			if (n !== void 0) {
				var i = n(t);
				if (_p) {
					wt(!0);
					try {
						n(t);
					} finally {
						wt(!1);
					}
				}
			} else i = t;
			return r.memoizedState = r.baseState = i, e = {
				pending: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: e,
				lastRenderedState: i
			}, r.queue = e, e = e.dispatch = og.bind(null, B, e), [r.memoizedState, e];
		},
		useRef: function(e) {
			var t = im();
			return e = { current: e }, t.memoizedState = e;
		},
		useState: function(e) {
			e = bm(e);
			var t = e.queue, n = sg.bind(null, B, t);
			return t.dispatch = n, [e.memoizedState, n];
		},
		useDebugValue: yh,
		useDeferredValue: function(e, t) {
			return Sh(im(), e, t);
		},
		useTransition: function() {
			var e = bm(!1);
			return e = wh.bind(null, B, e.queue, !0, !1), im().memoizedState = e, [!1, e];
		},
		useSyncExternalStore: function(e, t, n) {
			var r = B, i = im();
			if (z) {
				if (n === void 0) throw Error(a(407));
				n = n();
			} else {
				if (n = t(), K === null) throw Error(a(349));
				J & 127 || hm(r, t, n);
			}
			i.memoizedState = n;
			var o = {
				value: n,
				getSnapshot: t
			};
			return i.queue = o, dh(_m.bind(null, r, o, e), [e]), r.flags |= 2048, sh(9, { destroy: void 0 }, gm.bind(null, r, o, n, t), null), n;
		},
		useId: function() {
			var e = im(), t = K.identifierPrefix;
			if (z) {
				var n = wl, r = Cl;
				n = (r & ~(1 << 32 - Tt(r) - 1)).toString(32) + n, t = "_" + t + "R_" + n, n = vp++, 0 < n && (t += "H" + n.toString(32)), t += "_";
			} else n = xp++, t = "_" + t + "r_" + n.toString(32) + "_";
			return e.memoizedState = t;
		},
		useHostTransitionStatus: ng,
		useFormState: nh,
		useActionState: nh,
		useOptimistic: function(e) {
			var t = im();
			t.memoizedState = t.baseState = e;
			var n = {
				pending: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: null,
				lastRenderedState: null
			};
			return t.queue = n, t = lg.bind(null, B, !0, n), n.dispatch = t, [e, t];
		},
		useMemoCache: lm,
		useCacheRefresh: function() {
			return im().memoizedState = ag.bind(null, B);
		},
		useEffectEvent: function(e) {
			var t = im(), n = { impl: e };
			return t.memoizedState = n, function() {
				if (G & 2) throw Error(a(440));
				return n.impl.apply(void 0, arguments);
			};
		}
	}, hg = {
		readContext: wu,
		use: cm,
		useCallback: bh,
		useContext: wu,
		useEffect: fh,
		useImperativeHandle: vh,
		useInsertionEffect: hh,
		useLayoutEffect: gh,
		useMemo: xh,
		useReducer: dm,
		useRef: ch,
		useState: function() {
			return dm(um);
		},
		useDebugValue: yh,
		useDeferredValue: function(e, t) {
			return Ch(am(), V.memoizedState, e, t);
		},
		useTransition: function() {
			var e = dm(um)[0], t = am().memoizedState;
			return [typeof e == "boolean" ? e : sm(e), t];
		},
		useSyncExternalStore: mm,
		useId: rg,
		useHostTransitionStatus: ng,
		useFormState: rh,
		useActionState: rh,
		useOptimistic: function(e, t) {
			return xm(am(), V, e, t);
		},
		useMemoCache: lm,
		useCacheRefresh: ig,
		useEffectEvent: mh
	}, gg = {
		readContext: wu,
		use: cm,
		useCallback: bh,
		useContext: wu,
		useEffect: fh,
		useImperativeHandle: vh,
		useInsertionEffect: hh,
		useLayoutEffect: gh,
		useMemo: xh,
		useReducer: pm,
		useRef: ch,
		useState: function() {
			return pm(um);
		},
		useDebugValue: yh,
		useDeferredValue: function(e, t) {
			var n = am();
			return V === null ? Sh(n, e, t) : Ch(n, V.memoizedState, e, t);
		},
		useTransition: function() {
			var e = pm(um)[0], t = am().memoizedState;
			return [typeof e == "boolean" ? e : sm(e), t];
		},
		useSyncExternalStore: mm,
		useId: rg,
		useHostTransitionStatus: ng,
		useFormState: oh,
		useActionState: oh,
		useOptimistic: function(e, t) {
			var n = am();
			return V === null ? (n.baseState = e, [e, n.queue.dispatch]) : xm(n, V, e, t);
		},
		useMemoCache: lm,
		useCacheRefresh: ig,
		useEffectEvent: mh
	};
	function _g(e, t, n, r) {
		t = e.memoizedState, n = n(r, t), n = n == null ? t : w({}, t, n), e.memoizedState = n, e.lanes === 0 && (e.updateQueue.baseState = n);
	}
	var vg = {
		enqueueSetState: function(e, t, n) {
			e = e._reactInternals;
			var r = t4(), i = hf(r);
			i.payload = t, n != null && (i.callback = n), (t = gf(e, i, r)) !== null && (i4(t, e, r), _f(t, e, r));
		},
		enqueueReplaceState: function(e, t, n) {
			e = e._reactInternals;
			var r = t4(), i = hf(r);
			i.tag = 1, i.payload = t, n != null && (i.callback = n), (t = gf(e, i, r)) !== null && (i4(t, e, r), _f(t, e, r));
		},
		enqueueForceUpdate: function(e, t) {
			e = e._reactInternals;
			var n = t4(), r = hf(n);
			r.tag = 2, t != null && (r.callback = t), (t = gf(e, r, n)) !== null && (i4(t, e, n), _f(t, e, n));
		}
	};
	function yg(e, t, n, r, i, a, o) {
		return typeof (e = e.stateNode).shouldComponentUpdate == "function" ? e.shouldComponentUpdate(r, a, o) : t.prototype && t.prototype.isPureReactComponent ? !hs(n, r) || !hs(i, a) : !0;
	}
	function bg(e, t, n, r) {
		e = t.state, typeof t.componentWillReceiveProps == "function" && t.componentWillReceiveProps(n, r), typeof t.UNSAFE_componentWillReceiveProps == "function" && t.UNSAFE_componentWillReceiveProps(n, r), t.state !== e && vg.enqueueReplaceState(t, t.state, null);
	}
	function xg(e, t) {
		var n = t;
		if ("ref" in t) for (var r in n = {}, t) r !== "ref" && (n[r] = t[r]);
		if (e = e.defaultProps) for (var i in n === t && (n = w({}, n)), e) n[i] === void 0 && (n[i] = e[i]);
		return n;
	}
	function Sg(e) {
		bc(e);
	}
	function Cg(e) {
		console.error(e);
	}
	function wg(e) {
		bc(e);
	}
	function Tg(e, t) {
		try {
			(0, e.onUncaughtError)(t.value, { componentStack: t.stack });
		} catch (e) {
			setTimeout(function() {
				throw e;
			});
		}
	}
	function Eg(e, t, n) {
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
	function e_(e, t, n) {
		return n = hf(n), n.tag = 3, n.payload = { element: null }, n.callback = function() {
			Tg(e, t);
		}, n;
	}
	function t_(e) {
		return e = hf(e), e.tag = 3, e;
	}
	function n_(e, t, n, r) {
		var i = n.type.getDerivedStateFromError;
		if (typeof i == "function") {
			var a = r.value;
			e.payload = function() {
				return i(a);
			}, e.callback = function() {
				Eg(t, n, r);
			};
		}
		var o = n.stateNode;
		o !== null && typeof o.componentDidCatch == "function" && (e.callback = function() {
			Eg(t, n, r), typeof i != "function" && (g2 === null ? g2 = /* @__PURE__ */ new Set([this]) : g2.add(this));
			var e = r.stack;
			this.componentDidCatch(r.value, { componentStack: e === null ? "" : e });
		});
	}
	function r_(e, t, n, r, i) {
		if (n.flags |= 32768, typeof r == "object" && r && typeof r.then == "function") {
			if ((t = n.alternate) !== null && xu(t, n, i, !0), (n = np.current) !== null) {
				switch (n.tag) {
					case 31:
					case 13:
					case 19: return rp === null ? g4() : n.alternate === null && r2 === 0 && (r2 = 3), n.flags &= -257, n.flags |= 65536, n.lanes = i, r === Cd ? n.flags |= 16384 : ((t = n.updateQueue) === null ? n.updateQueue = /* @__PURE__ */ new Set([r]) : t.add(r), u3(e, r, i)), !1;
					case 22: return n.flags |= 65536, r === Cd ? n.flags |= 16384 : ((t = n.updateQueue) === null ? (t = {
						transitions: null,
						markerInstances: null,
						retryQueue: /* @__PURE__ */ new Set([r])
					}, n.updateQueue = t) : (n = t.retryQueue) === null ? t.retryQueue = /* @__PURE__ */ new Set([r]) : n.add(r), u3(e, r, i)), !1;
				}
				throw Error(a(435, n.tag));
			}
			return u3(e, r, i), g4(), !1;
		}
		if (z) return (t = np.current) === null ? (r !== ou && (t = Error(a(423), { cause: r }), pu(hl(t, n))), e = e.current.alternate, e.flags |= 65536, i &= -i, e.lanes |= i, r = hl(r, n), i = e_(e.stateNode, r, i), vf(e, i), r2 !== 4 && (r2 = 2)) : (!(t.flags & 65536) && (t.flags |= 256), t.flags |= 65536, t.lanes = i, r !== ou && (e = Error(a(422), { cause: r }), pu(hl(e, n)))), !1;
		var o = Error(a(520), { cause: r });
		if (o = hl(o, n), l2 === null ? l2 = [o] : l2.push(o), r2 !== 4 && (r2 = 2), t === null) return !0;
		r = hl(r, n), n = t;
		do {
			switch (n.tag) {
				case 3: return n.flags |= 65536, e = i & -i, n.lanes |= e, e = e_(n.stateNode, r, e), vf(n, e), !1;
				case 1:
					if (t = n.type, o = n.stateNode, !(n.flags & 128) && (typeof t.getDerivedStateFromError == "function" || o !== null && typeof o.componentDidCatch == "function" && (g2 === null || !g2.has(o)))) return n.flags |= 65536, i &= -i, n.lanes |= i, i = t_(i), n_(i, e, n, r), vf(n, i), !1;
					break;
				case 22: if (n.memoizedState !== null) return n.flags |= 65536, !1;
			}
			n = n.return;
		} while (n !== null);
		return !1;
	}
	var i_ = Error(a(461)), a_ = !1;
	function o_(e, t, n, r) {
		t.child = e === null ? df(t, null, n, r) : uf(t, e.child, n, r);
	}
	function s_(e, t, n, r, i) {
		n = n.render;
		var a = t.ref;
		if ("ref" in r) {
			var o = {};
			for (var s in r) s !== "ref" && (o[s] = r[s]);
		} else o = r;
		return Cu(t), r = wp(e, t, n, o, a, i), s = tm(), e !== null && !a_ ? (nm(e, t, i), c1(e, t, i)) : (z && s && eu(t), t.flags |= 1, o_(e, t, r, i), t.child);
	}
	function c_(e, t, n, r, i) {
		if (e === null) {
			var a = n.type;
			return typeof a == "function" && !ol(a) && a.defaultProps === void 0 && n.compare === null ? (t.tag = 15, t.type = a, l_(e, t, a, r, i)) : (e = ll(n.type, null, r, t, t.mode, i), e.ref = t.ref, e.return = t, t.child = e);
		}
		if (a = e.child, !l1(e, i)) {
			var o = a.memoizedProps;
			if (n = n.compare, n = n === null ? hs : n, n(o, r) && e.ref === t.ref) return c1(e, t, i);
		}
		return t.flags |= 1, e = sl(a, r), e.ref = t.ref, e.return = t, t.child = e;
	}
	function l_(e, t, n, r, i) {
		if (e !== null) {
			var a = e.memoizedProps;
			if (hs(a, r) && e.ref === t.ref) {
				if (a_ = !1, t.pendingProps = r = a, l1(e, i)) e.flags & 131072 && (a_ = !0);
				else return t.lanes = e.lanes, c1(e, t, i);
			}
		}
		return __(e, t, n, r, i);
	}
	function u_(e, t, n, r) {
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
				return f_(e, t, a, n, r);
			}
			if (n & 536870912) t.memoizedState = {
				baseLanes: 0,
				cachePool: null
			}, e !== null && vd(t, a === null ? null : a.cachePool), a === null ? ep() : Ef(t, a), op(t);
			else return r = t.lanes = 536870912, f_(e, t, a === null ? n : a.baseLanes | n, n, r);
		} else a === null ? (e !== null && vd(t, null), ep(), sp()) : (vd(t, a.cachePool), Ef(t, a), sp(), t.memoizedState = null);
		return o_(e, t, i, n), t.child;
	}
	function d_(e, t) {
		return e !== null && e.tag === 22 || t.stateNode !== null || (t.stateNode = {
			_visibility: 1,
			_pendingMarkers: null,
			_retryCache: null,
			_transitions: null
		}), t.sibling;
	}
	function f_(e, t, n, r, i) {
		var a = _d();
		return a = a === null ? null : {
			parent: rd._currentValue,
			pool: a
		}, t.memoizedState = {
			baseLanes: n,
			cachePool: a
		}, e !== null && vd(t, null), ep(), op(t), e !== null && xu(e, t, r, !0), t.childLanes = i, null;
	}
	function p_(e, t) {
		return t = E_({
			mode: t.mode,
			children: t.children
		}, e.mode), t.ref = e.ref, e.child = t, t.return = e, t;
	}
	function m_(e, t, n) {
		return uf(t, e.child, null, n), e = p_(t, t.pendingProps), e.flags |= 2, cp(t), t.memoizedState = null, e;
	}
	function h_(e, t, n) {
		var r = t.pendingProps, i = !!(t.flags & 128);
		if (t.flags &= -129, e === null) {
			if (z) {
				if (r.mode === "hidden") return e = p_(t, r), t.lanes = 536870912, e.memoizedState = {
					baseLanes: 0,
					cachePool: null
				}, d_(null, e);
				if (ap(t), (e = R) ? (e = T8(e, au), (e = e !== null && e.data === "&" ? e : null) !== null && (t.memoizedState = {
					dehydrated: e,
					treeContext: Sl === null ? null : {
						id: Cl,
						overflow: wl
					},
					retryLane: 536870912,
					hydrationErrors: null
				}, n = fl(e), n.return = t, t.child = n, ru = t, R = null)) : e = null, e === null) throw su(t);
				return t.lanes = 536870912, null;
			}
			return p_(t, r);
		}
		var o = e.memoizedState;
		if (o !== null) {
			var s = o.dehydrated;
			if (ap(t), i) {
				if (t.flags & 256) t.flags &= -257, t = m_(e, t, n);
				else if (t.memoizedState !== null) t.child = e.child, t.flags |= 128, t = null;
				else throw Error(a(558));
			} else if (a_ || xu(e, t, n, !1), i = (n & e.childLanes) !== 0, a_ || i) {
				if (wf.current === null) {
					if ((r = K) !== null && (s = _n(r, n)) !== 0 && s !== o.retryLane) throw o.retryLane = s, el(e, s), i4(r, e, s), i_;
					g4();
				}
				t = m_(e, t, n);
			} else e = o.treeContext, R = nx(s.nextSibling), ru = t, z = !0, iu = null, au = !1, e !== null && nu(t, e), t = p_(t, r), t.flags |= 0x8001000;
			return t;
		}
		return e = sl(e.child, {
			mode: r.mode,
			children: r.children
		}), e.ref = t.ref, t.child = e, e.return = t, e;
	}
	function g_(e, t) {
		var n = t.ref;
		if (n === null) e !== null && e.ref !== null && (t.flags |= 4194816);
		else {
			if (typeof n != "function" && typeof n != "object") throw Error(a(284));
			(e === null || e.ref !== n) && (t.flags |= 4194816);
		}
	}
	function __(e, t, n, r, i) {
		return Cu(t), n = wp(e, t, n, r, void 0, i), r = tm(), e !== null && !a_ ? (nm(e, t, i), c1(e, t, i)) : (z && r && eu(t), t.flags |= 1, o_(e, t, n, i), t.child);
	}
	function v_(e, t, n, r, i, a) {
		return Cu(t), t.updateQueue = null, n = Ep(t, r, n, i), Tp(e), r = tm(), e !== null && !a_ ? (nm(e, t, a), c1(e, t, a)) : (z && r && eu(t), t.flags |= 1, o_(e, t, n, a), t.child);
	}
	function y_(e, t, n, r, i) {
		if (Cu(t), t.stateNode === null) {
			var a = rl, o = n.contextType;
			typeof o == "object" && o && (a = wu(o)), a = new n(r, a), t.memoizedState = a.state !== null && a.state !== void 0 ? a.state : null, a.updater = vg, t.stateNode = a, a._reactInternals = t, a = t.stateNode, a.props = r, a.state = t.memoizedState, a.refs = {}, pf(t), o = n.contextType, a.context = typeof o == "object" && o ? wu(o) : rl, a.state = t.memoizedState, typeof (o = n.getDerivedStateFromProps) == "function" && (_g(t, n, o, r), a.state = t.memoizedState), typeof n.getDerivedStateFromProps == "function" || typeof a.getSnapshotBeforeUpdate == "function" || typeof a.UNSAFE_componentWillMount != "function" && typeof a.componentWillMount != "function" || (o = a.state, typeof a.componentWillMount == "function" && a.componentWillMount(), typeof a.UNSAFE_componentWillMount == "function" && a.UNSAFE_componentWillMount(), o !== a.state && vg.enqueueReplaceState(a, a.state, null), xf(t, r, a, i), bf(), a.state = t.memoizedState), typeof a.componentDidMount == "function" && (t.flags |= 4194308), r = !0;
		} else if (e === null) {
			a = t.stateNode;
			var s = t.memoizedProps, c = xg(n, s);
			a.props = c;
			var l = a.context, u = n.contextType;
			o = rl, typeof u == "object" && u && (o = wu(u));
			var d = n.getDerivedStateFromProps;
			u = typeof d == "function" || typeof a.getSnapshotBeforeUpdate == "function", s = t.pendingProps !== s, u || typeof a.UNSAFE_componentWillReceiveProps != "function" && typeof a.componentWillReceiveProps != "function" || (s || l !== o) && bg(t, a, r, o), ff = !1;
			var f = t.memoizedState;
			a.state = f, xf(t, r, a, i), bf(), l = t.memoizedState, s || f !== l || ff ? (typeof d == "function" && (_g(t, n, d, r), l = t.memoizedState), (c = ff || yg(t, n, c, r, f, l, o)) ? (u || typeof a.UNSAFE_componentWillMount != "function" && typeof a.componentWillMount != "function" || (typeof a.componentWillMount == "function" && a.componentWillMount(), typeof a.UNSAFE_componentWillMount == "function" && a.UNSAFE_componentWillMount()), typeof a.componentDidMount == "function" && (t.flags |= 4194308)) : (typeof a.componentDidMount == "function" && (t.flags |= 4194308), t.memoizedProps = r, t.memoizedState = l), a.props = r, a.state = l, a.context = o, r = c) : (typeof a.componentDidMount == "function" && (t.flags |= 4194308), r = !1);
		} else {
			a = t.stateNode, mf(e, t), o = t.memoizedProps, u = xg(n, o), a.props = u, d = t.pendingProps, f = a.context, l = n.contextType, c = rl, typeof l == "object" && l && (c = wu(l)), s = n.getDerivedStateFromProps, (l = typeof s == "function" || typeof a.getSnapshotBeforeUpdate == "function") || typeof a.UNSAFE_componentWillReceiveProps != "function" && typeof a.componentWillReceiveProps != "function" || (o !== d || f !== c) && bg(t, a, r, c), ff = !1, f = t.memoizedState, a.state = f, xf(t, r, a, i), bf();
			var p = t.memoizedState;
			o !== d || f !== p || ff || e !== null && e.dependencies !== null && Su(e.dependencies) ? (typeof s == "function" && (_g(t, n, s, r), p = t.memoizedState), (u = ff || yg(t, n, u, r, f, p, c) || e !== null && e.dependencies !== null && Su(e.dependencies)) ? (l || typeof a.UNSAFE_componentWillUpdate != "function" && typeof a.componentWillUpdate != "function" || (typeof a.componentWillUpdate == "function" && a.componentWillUpdate(r, p, c), typeof a.UNSAFE_componentWillUpdate == "function" && a.UNSAFE_componentWillUpdate(r, p, c)), typeof a.componentDidUpdate == "function" && (t.flags |= 4), typeof a.getSnapshotBeforeUpdate == "function" && (t.flags |= 1024)) : (typeof a.componentDidUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 4), typeof a.getSnapshotBeforeUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 1024), t.memoizedProps = r, t.memoizedState = p), a.props = r, a.state = p, a.context = c, r = u) : (typeof a.componentDidUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 4), typeof a.getSnapshotBeforeUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 1024), r = !1);
		}
		return a = r, g_(e, t), r = !!(t.flags & 128), a || r ? (a = t.stateNode, n = r && typeof n.getDerivedStateFromError != "function" ? null : a.render(), t.flags |= 1, e !== null && r ? (t.child = uf(t, e.child, null, i), t.child = uf(t, null, n, i)) : o_(e, t, n, i), t.memoizedState = a.state, e = t.child) : e = c1(e, t, i), e;
	}
	function b_(e, t, n, r) {
		return du(), t.flags |= 256, o_(e, t, n, r), t.child;
	}
	var x_ = {
		dehydrated: null,
		treeContext: null,
		retryLane: 0,
		hydrationErrors: null
	};
	function S_(e) {
		return {
			baseLanes: e,
			cachePool: yd()
		};
	}
	function C_(e, t, n) {
		return e = e === null ? 0 : e.childLanes & ~n, t && (e |= s2), e;
	}
	function w_(e, t, n) {
		var r = t.pendingProps, i = !1, a = !!(t.flags & 128), o;
		if ((o = a) || (o = e !== null && e.memoizedState === null ? !1 : !!(lp.current & 2)), o && (i = !0, t.flags &= -129), o = !!(t.flags & 32), t.flags &= -33, e === null) {
			if (z) {
				if (i ? ip(t) : sp(), (e = R) ? (e = T8(e, au), (e = e !== null && e.data !== "&" ? e : null) !== null && (t.memoizedState = {
					dehydrated: e,
					treeContext: Sl === null ? null : {
						id: Cl,
						overflow: wl
					},
					retryLane: 536870912,
					hydrationErrors: null
				}, n = fl(e), n.return = t, t.child = n, ru = t, R = null)) : e = null, e === null) throw su(t);
				return t.lanes = ex(e) ? 32 : 536870912, null;
			}
			return a = r.children, r = r.fallback, i ? (sp(), i = t.mode, a = E_({
				mode: "hidden",
				children: a
			}, i), r = ul(r, i, n, null), a.return = t, r.return = t, a.sibling = r, t.child = a, r = t.child, r.memoizedState = S_(n), r.childLanes = C_(e, o, n), t.memoizedState = x_, d_(null, r)) : (ip(t), T_(t, a));
		}
		var s = e.memoizedState;
		if (s !== null) {
			var c = s.dehydrated;
			if (c !== null) return t1(e, t, a, o, r, c, s, n);
		}
		return i ? (sp(), i = r.fallback, a = t.mode, s = e.child, c = s.sibling, r = sl(s, {
			mode: "hidden",
			children: r.children
		}), r.subtreeFlags = s.subtreeFlags & 0x47f00000, c === null ? (i = ul(i, a, n, null), i.flags |= 2) : i = sl(c, i), i.return = t, r.return = t, r.sibling = i, t.child = r, d_(null, r), r = t.child, (i = e.child.memoizedState) === null ? i = S_(n) : ((a = i.cachePool) === null ? a = yd() : (s = rd._currentValue, a = a.parent === s ? a : {
			parent: s,
			pool: s
		}), i = {
			baseLanes: i.baseLanes | n,
			cachePool: a
		}), r.memoizedState = i, r.childLanes = C_(e, o, n), t.memoizedState = x_, d_(e.child, r)) : (ip(t), n = e.child, e = n.sibling, n = sl(n, {
			mode: "visible",
			children: r.children
		}), n.return = t, n.sibling = null, e !== null && ((o = t.deletions) === null ? (t.deletions = [e], t.flags |= 16) : o.push(e)), t.child = n, t.memoizedState = null, n);
	}
	function T_(e, t) {
		return t = E_({
			mode: "visible",
			children: t
		}, e.mode), t.return = e, e.child = t;
	}
	function E_(e, t) {
		return e = al(22, e, null, t), e.lanes = 0, e;
	}
	function e1(e, t, n) {
		return uf(t, e.child, null, n), e = T_(t, t.pendingProps.children), e.flags |= 2, t.memoizedState = null, e;
	}
	function t1(e, t, n, r, i, o, s, c) {
		if (n) return t.flags & 256 ? (ip(t), t.flags &= -257, e1(e, t, c)) : t.memoizedState === null ? (sp(), o = i.fallback, s = t.mode, i = E_({
			mode: "visible",
			children: i.children
		}, s), o = ul(o, s, c, null), o.flags |= 2, i.return = t, o.return = t, i.sibling = o, t.child = i, uf(t, e.child, null, c), i = t.child, i.memoizedState = S_(c), i.childLanes = C_(e, r, c), t.memoizedState = x_, d_(null, i)) : (sp(), t.child = e.child, t.flags |= 128, null);
		if (ip(t), ex(o)) {
			if (r = o.nextSibling && o.nextSibling.dataset) var l = r.dgst;
			return (r = l) !== "" && (i = Error(a(419)), i.stack = "", i.digest = r, pu({
				value: i,
				source: null,
				stack: null
			})), e1(e, t, c);
		}
		if (a_ || xu(e, t, c, !1), r = (c & e.childLanes) !== 0, a_ || r) {
			if (wf.current !== null) return e1(e, t, c);
			if ((r = K) !== null && (i = _n(r, c)) !== 0 && i !== s.retryLane) throw s.retryLane = i, el(e, i), i4(r, e, i), i_;
			return E8(o) || g4(), e1(e, t, c);
		}
		return E8(o) ? (t.flags |= 192, t.child = e.child, null) : (e = s.treeContext, R = nx(o.nextSibling), ru = t, z = !0, iu = null, au = !1, e !== null && nu(t, e), t = T_(t, i.children), t.flags |= 0x8001000, t);
	}
	function n1(e, t, n) {
		e.lanes |= t;
		var r = e.alternate;
		r !== null && (r.lanes |= t), yu(e.return, t, n);
	}
	function r1(e) {
		for (var t = null; e !== null;) {
			var n = e.alternate;
			n !== null && fp(n) === null && (t = e), e = e.sibling;
		}
		return t;
	}
	function i1(e, t, n, r, i, a) {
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
	function a1(e) {
		var t = e.child;
		for (e.child = null; t !== null;) {
			var n = t.sibling;
			t.sibling = e.child, e.child = t, t = n;
		}
	}
	function o1(e, t, n) {
		var r = t.pendingProps, i = r.revealOrder, a = r.tail;
		r = r.children;
		var o = lp.current;
		if (t.flags & 128) return up(t, o), null;
		var s = !!(o & 2);
		if (s ? (o = o & 1 | 2, t.flags |= 128) : o &= 1, up(t, o), i === "backwards" && e !== null ? (a1(e), o_(e, t, r, n), a1(e)) : o_(e, t, r, n), r = z ? yl : 0, !s && e !== null && e.flags & 128) e: for (e = t.child; e !== null;) {
			if (e.tag === 13) e.memoizedState !== null && n1(e, n, t);
			else if (e.tag === 19) n1(e, n, t);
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
				(n = r1(t.child)) === null ? (i = t.child, t.child = null) : (i = n.sibling, n.sibling = null, a1(t)), i1(t, !0, i, null, a, r);
				break;
			case "unstable_legacy-backwards":
				for (n = null, i = t.child, t.child = null; i !== null;) {
					if ((e = i.alternate) !== null && fp(e) === null) {
						t.child = i;
						break;
					}
					e = i.sibling, i.sibling = n, n = i, i = e;
				}
				i1(t, !0, n, null, a, r);
				break;
			case "together":
				i1(t, !1, null, null, void 0, r);
				break;
			case "independent":
				t.memoizedState = null;
				break;
			default: (n = r1(t.child)) === null ? (i = t.child, t.child = null) : (i = n.sibling, n.sibling = null), i1(t, !1, i, n, a, r);
		}
		return t.child;
	}
	function s1(e, t, n) {
		var r = t.pendingProps;
		return _u(t, t.type, r.value), o_(e, t, r.children, n), t.child;
	}
	function c1(e, t, n) {
		if (e !== null && (t.dependencies = e.dependencies), i2 |= t.lanes, (n & t.childLanes) === 0) {
			if (e !== null) {
				if (xu(e, t, n, !1), (n & t.childLanes) === 0) return null;
			} else return null;
		}
		if (e !== null && t.child !== e.child) throw Error(a(153));
		if (t.child !== null) {
			for (e = t.child, n = sl(e, e.pendingProps), t.child = n, n.return = t; e.sibling !== null;) e = e.sibling, n = n.sibling = sl(e, e.pendingProps), n.return = t;
			n.sibling = null;
		}
		return t.child;
	}
	function l1(e, t) {
		return (e.lanes & t) !== 0 || !!((e = e.dependencies) !== null && Su(e));
	}
	function u1(e, t, n) {
		switch (t.tag) {
			case 3:
				Ee(t, t.stateNode.containerInfo), _u(t, rd, e.memoizedState.cache), du();
				break;
			case 27:
			case 5:
				tt(t);
				break;
			case 4:
				Ee(t, t.stateNode.containerInfo);
				break;
			case 10:
				_u(t, t.type, t.memoizedProps.value);
				break;
			case 31:
				if (t.memoizedState !== null) return t.flags |= 128, ap(t), null;
				break;
			case 13:
				var r = t.memoizedState;
				if (r !== null) {
					if (r.dehydrated !== null) return ip(t), t.flags |= 128, null;
					r = xu(e, t, n, !1);
					var i = t.child.childLanes;
					return r || (n & i) !== 0 ? w_(e, t, n) : (ip(t), (e = c1(e, t, n)) === null ? null : e.sibling);
				}
				ip(t);
				break;
			case 19:
				if (t.flags & 128) return o1(e, t, n);
				if (i = !!(e.flags & 128), r = (n & t.childLanes) !== 0, r ||= (xu(e, t, n, !1), (n & t.childLanes) !== 0), i) {
					if (r) return o1(e, t, n);
					t.flags |= 128;
				}
				if ((i = t.memoizedState) !== null && (i.rendering = null, i.tail = null, i.lastEffect = null), up(t, lp.current), r) break;
				return null;
			case 22: return t.lanes = 0, u_(e, t, n, t.pendingProps);
			case 24: _u(t, rd, e.memoizedState.cache);
		}
		return c1(e, t, n);
	}
	function d1(e, t, n) {
		if (e !== null) {
			if (e.memoizedProps !== t.pendingProps) a_ = !0;
			else {
				if (!l1(e, n) && !(t.flags & 128)) return a_ = !1, u1(e, t, n);
				a_ = !!(e.flags & 131072);
			}
		} else a_ = !1, z && t.flags & 1048576 && El(t, yl, t.index);
		switch (t.lanes = 0, t.tag) {
			case 16:
				e: {
					var r = t.pendingProps;
					if (e = Ed(t.elementType), t.type = e, typeof e == "function") ol(e) ? (r = xg(e, r), t.tag = 1, t = y_(null, t, e, r, n)) : (t.tag = 0, t = __(null, t, e, r, n));
					else {
						if (e != null) {
							var i = e.$$typeof;
							if (i === ne) {
								t.tag = 11, t = s_(null, t, e, r, n);
								break e;
							}
							if (i === ae) {
								t.tag = 14, t = c_(null, t, e, r, n);
								break e;
							}
							if (i === A) {
								t.tag = 10, t.type = e, t = s1(null, t, n);
								break e;
							}
						}
						throw t = he(e) || e, Error(a(306, t, ""));
					}
				}
				return t;
			case 0: return __(e, t, t.type, t.pendingProps, n);
			case 1: return r = t.type, i = xg(r, t.pendingProps), y_(e, t, r, i, n);
			case 3:
				e: {
					if (Ee(t, t.stateNode.containerInfo), e === null) throw Error(a(387));
					r = t.pendingProps;
					var o = t.memoizedState;
					i = o.element, mf(e, t), xf(t, r, null, n);
					var s = t.memoizedState;
					if (r = s.cache, _u(t, rd, r), r !== o.cache && bu(t, [rd], n, !0), bf(), r = s.element, o.isDehydrated) {
						if (o = {
							element: r,
							isDehydrated: !1,
							cache: s.cache
						}, t.updateQueue.baseState = o, t.memoizedState = o, t.flags & 256) {
							t = b_(e, t, r, n);
							break e;
						}
						if (r !== i) {
							i = hl(Error(a(424)), t), pu(i), t = b_(e, t, r, n);
							break e;
						}
						for (e = (e = t.stateNode.containerInfo).nodeType === 9 ? e.body : e.nodeName === "HTML" ? e.ownerDocument.body : e, R = nx(e.firstChild), ru = t, z = !0, iu = null, au = !0, n = df(t, null, r, n), t.child = n; n;) n.flags = n.flags & -3 | 0x8001000, n = n.sibling;
					} else {
						if (du(), r === i) {
							t = c1(e, t, n);
							break e;
						}
						o_(e, t, r, n);
					}
					t = t.child;
				}
				return t;
			case 26: return g_(e, t), e === null ? (n = gx(t.type, null, t.pendingProps, null)) ? t.memoizedState = n : z || (t.stateNode = ob(t.type, t.pendingProps, we.current, t)) : t.memoizedState = gx(t.type, e.memoizedProps, t.pendingProps, e.memoizedState), null;
			case 27: return tt(t), e === null && z && (r = t.stateNode = sx(t.type, t.pendingProps, we.current), ru = t, au = !0, i = R, hb(t.type) ? (rx = i, R = nx(r.firstChild)) : R = i), o_(e, t, t.pendingProps.children, n), g_(e, t), e === null && (t.flags |= 4194304), t.child;
			case 5: return e === null && z && ((i = r = R) && ((r = C8(r, t.type, t.pendingProps, au)) === null ? i = !1 : (t.stateNode = r, ru = t, R = nx(r.firstChild), au = !1, i = !0)), i || su(t)), tt(t), i = t.type, o = t.pendingProps, s = e === null ? null : e.memoizedProps, r = o.children, sb(i, o) ? r = null : s !== null && sb(i, s) && (t.flags |= 32), t.memoizedState !== null && (i = wp(e, t, em, null, null, n), _5._currentValue = i), g_(e, t), o_(e, t, r, n), t.child;
			case 6: return e === null && z && ((e = n = R) && ((n = w8(n, t.pendingProps, au)) === null ? e = !1 : (t.stateNode = n, ru = t, R = null, e = !0)), e || su(t)), null;
			case 13: return w_(e, t, n);
			case 4: return Ee(t, t.stateNode.containerInfo), r = t.pendingProps, e === null ? t.child = uf(t, null, r, n) : o_(e, t, r, n), t.child;
			case 11: return s_(e, t, t.type, t.pendingProps, n);
			case 7: return r = t.pendingProps, g_(e, t), o_(e, t, r, n), t.child;
			case 8:
			case 12: return o_(e, t, t.pendingProps.children, n), t.child;
			case 10: return s1(e, t, n);
			case 9: return i = t.type._context, r = t.pendingProps.children, Cu(t), i = wu(i), r = r(i), t.flags |= 1, o_(e, t, r, n), t.child;
			case 14: return c_(e, t, t.type, t.pendingProps, n);
			case 15: return l_(e, t, t.type, t.pendingProps, n);
			case 19: return o1(e, t, n);
			case 31: return h_(e, t, n);
			case 22: return u_(e, t, n, t.pendingProps);
			case 24: return Cu(t), r = wu(rd), e === null ? ((i = _d()) === null && (i = K, o = id(), i.pooledCache = o, o.refCount++, o !== null && (i.pooledCacheLanes |= n), i = o), t.memoizedState = {
				parent: r,
				cache: i
			}, pf(t), _u(t, rd, i)) : ((e.lanes & n) !== 0 && (mf(e, t), xf(t, null, null, n), bf()), i = e.memoizedState, o = t.memoizedState, i.parent === r ? (r = o.cache, _u(t, rd, r), r !== i.cache && bu(t, [rd], n, !0)) : (i = {
				parent: r,
				cache: r
			}, t.memoizedState = i, t.lanes === 0 && (t.memoizedState = t.updateQueue.baseState = i), _u(t, rd, r))), o_(e, t, t.pendingProps.children, n), t.child;
			case 30: return t.stateNode === null && (t.stateNode = {
				autoName: null,
				paired: null,
				clones: null,
				ref: null
			}), (r = t.pendingProps).name != null && r.name !== "auto" ? t.flags |= e === null ? 18882560 : 18874368 : z && eu(t), e !== null && e.memoizedProps.name !== r.name ? t.flags |= 4194816 : g_(e, t), o_(e, t, r.children, n), t.child;
			case 29: throw t.pendingProps;
		}
		throw Error(a(156, t.tag));
	}
	function f1(e) {
		e.flags |= 4;
	}
	function p1(e, t, n, r, i) {
		var a;
		if ((a = !!(e.mode & 32)) && (a = n === null ? i5(t, r) : i5(t, r) && (r.src !== n.src || r.srcSet !== n.srcSet)), a) {
			if (e.flags |= 16777216, (i & 335544128) === i) {
				if (e.stateNode.complete) e.flags |= 8192;
				else if (p4()) e.flags |= 8192;
				else throw ef = Cd, xd;
			}
		} else e.flags &= -16777217;
	}
	function m1(e, t) {
		if (t.type !== "stylesheet" || t.state.loading & 4) e.flags &= -16777217;
		else if (e.flags |= 16777216, !a5(t)) {
			if (p4()) e.flags |= 8192;
			else throw ef = Cd, xd;
		}
	}
	function h1(e, t) {
		t !== null && (e.flags |= 4), e.flags & 16384 && (t = e.tag === 22 ? 536870912 : ln(), e.lanes |= t, c2 |= t);
	}
	function g1(e, t) {
		if (!z) switch (e.tailMode) {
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
	function H(e) {
		var t = e.alternate !== null && e.alternate.child === e.child, n = 0, r = 0;
		if (t) for (var i = e.child; i !== null;) n |= i.lanes | i.childLanes, r |= i.subtreeFlags & 0x47f00000, r |= i.flags & 0x47f00000, i.return = e, i = i.sibling;
		else for (i = e.child; i !== null;) n |= i.lanes | i.childLanes, r |= i.subtreeFlags, r |= i.flags, i.return = e, i = i.sibling;
		return e.subtreeFlags |= r, e.childLanes = n, t;
	}
	function _1(e, t, n) {
		var r = t.pendingProps;
		switch (tu(t), t.tag) {
			case 16:
			case 15:
			case 0:
			case 11:
			case 7:
			case 8:
			case 12:
			case 9:
			case 14:
			case 1: return H(t), null;
			case 3: return n = t.stateNode, r = null, e !== null && (r = e.memoizedState.cache), t.memoizedState.cache !== r && (t.flags |= 2048), vu(rd), et(), n.pendingContext && (n.context = n.pendingContext, n.pendingContext = null), (e === null || e.child === null) && (uu(t) ? f1(t) : e === null || e.memoizedState.isDehydrated && !(t.flags & 256) || (t.flags |= 1024, fu())), H(t), null;
			case 26:
				var i = t.type, o = t.memoizedState;
				return e === null ? (f1(t), o === null ? (H(t), p1(t, i, null, r, n)) : (H(t), m1(t, o))) : o ? o === e.memoizedState ? (H(t), t.flags &= -16777217) : (f1(t), H(t), m1(t, o)) : ((e = e.memoizedProps) !== r && f1(t), H(t), p1(t, i, e, r, n)), null;
			case 27:
				if (nt(t), n = we.current, i = t.type, e !== null && t.stateNode != null) e.memoizedProps !== r && f1(t);
				else {
					if (!r) {
						if (t.stateNode === null) throw Error(a(166));
						return H(t), t.subtreeFlags &= -33554433, null;
					}
					e = Se.current, uu(t) ? cu(t, e) : (e = sx(i, r, n), t.stateNode = e, f1(t));
				}
				return H(t), t.subtreeFlags &= -33554433, null;
			case 5:
				if (nt(t), i = t.type, e !== null && t.stateNode != null) e.memoizedProps !== r && f1(t);
				else {
					if (!r) {
						if (t.stateNode === null) throw Error(a(166));
						return H(t), t.subtreeFlags &= -33554433, null;
					}
					if (o = Se.current, uu(t)) cu(t, o);
					else {
						var s = rb(we.current);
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
						o[Cn] = t, o[wn] = r;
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
						r && f1(t);
					}
				}
				return H(t), t.subtreeFlags &= -33554433, p1(t, t.type, e === null ? null : e.memoizedProps, t.pendingProps, n), null;
			case 6:
				if (e && t.stateNode != null) e.memoizedProps !== r && f1(t);
				else {
					if (typeof r != "string" && t.stateNode === null) throw Error(a(166));
					if (e = we.current, uu(t)) {
						if (e = t.stateNode, n = t.memoizedProps, r = null, (i = ru) !== null) switch (i.tag) {
							case 27:
							case 5: r = i.memoizedProps;
						}
						e[Cn] = t, (e = !!(e.nodeValue === n || r !== null && !0 === r.suppressHydrationWarning || x6(e.nodeValue, n))) || su(t, !0);
					} else e = rb(e).createTextNode(r), e[Cn] = t, t.stateNode = e;
				}
				return H(t), null;
			case 31:
				if (n = t.memoizedState, e === null || e.memoizedState !== null) {
					if (r = uu(t), n !== null) {
						if (e === null) {
							if (!r) throw Error(a(318));
							if (e = t.memoizedState, !(e = e === null ? null : e.dehydrated)) throw Error(a(557));
							e[Cn] = t;
						} else du(), !(t.flags & 128) && (t.memoizedState = null), t.flags |= 4;
						H(t), e = !1;
					} else n = fu(), e !== null && e.memoizedState !== null && (e.memoizedState.hydrationErrors = n), e = !0;
					if (!e) return t.flags & 256 ? (cp(t), t) : (cp(t), null);
					if (t.flags & 128) throw Error(a(558));
				}
				return H(t), null;
			case 13:
				if (r = t.memoizedState, e === null || e.memoizedState !== null && e.memoizedState.dehydrated !== null) {
					if (i = uu(t), r !== null && r.dehydrated !== null) {
						if (e === null) {
							if (!i) throw Error(a(318));
							if (i = t.memoizedState, !(i = i === null ? null : i.dehydrated)) throw Error(a(317));
							i[Cn] = t;
						} else du(), !(t.flags & 128) && (t.memoizedState = null), t.flags |= 4;
						H(t), i = !1;
					} else i = fu(), e !== null && e.memoizedState !== null && (e.memoizedState.hydrationErrors = i), i = !0;
					if (!i) return t.flags & 256 ? (cp(t), t) : (cp(t), null);
				}
				return cp(t), t.flags & 128 ? (t.lanes = n, t) : (n = r !== null, e = e !== null && e.memoizedState !== null, n && (r = t.child, i = null, r.alternate !== null && r.alternate.memoizedState !== null && r.alternate.memoizedState.cachePool !== null && (i = r.alternate.memoizedState.cachePool.pool), o = null, r.memoizedState !== null && r.memoizedState.cachePool !== null && (o = r.memoizedState.cachePool.pool), o !== i && (r.flags |= 2048)), n !== e && n && (t.child.flags |= 8192), h1(t, t.updateQueue), H(t), null);
			case 4: return et(), e === null && d6(t.stateNode.containerInfo), t.flags |= 67108864, H(t), null;
			case 10: return vu(t.type), H(t), null;
			case 19:
				if (dp(t), (r = t.memoizedState) === null) return H(t), null;
				if (i = !!(t.flags & 128), (o = r.rendering) === null) {
					if (i) g1(r, !1);
					else {
						if (r2 !== 0 || e !== null && e.flags & 128) for (e = t.child; e !== null;) {
							if ((o = fp(e)) !== null) {
								for (t.flags |= 128, g1(r, !1), e = o.updateQueue, t.updateQueue = e, h1(t, e), t.subtreeFlags = 0, e = n, n = t.child; n !== null;) cl(n, e), n = n.sibling;
								return up(t, lp.current & 1 | 2), z && Tl(t, r.treeForkCount), t.child;
							}
							e = e.sibling;
						}
						r.tail !== null && pt() > m2 && (t.flags |= 128, i = !0, g1(r, !1), t.lanes = 4194304);
					}
				} else {
					if (!i) {
						if ((e = fp(o)) !== null) {
							if (t.flags |= 128, i = !0, e = e.updateQueue, t.updateQueue = e, h1(t, e), g1(r, !0), r.tail === null && r.tailMode !== "collapsed" && r.tailMode !== "visible" && !o.alternate && !z) return H(t), null;
						} else 2 * pt() - r.renderingStartTime > m2 && n !== 536870912 && (t.flags |= 128, i = !0, g1(r, !1), t.lanes = 4194304);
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
					return r.rendering = e, r.tail = e.sibling, r.renderingStartTime = pt(), e.sibling = null, o = lp.current, o = i ? o & 1 | 2 : o & 1, r.tailMode === "visible" || r.tailMode === "collapsed" || !n || z ? up(t, o) : (n = o, N(np, t), N(lp, n), rp === null && (rp = t)), z && Tl(t, r.treeForkCount), e;
				}
				return H(t), null;
			case 22:
			case 23: return cp(t), tp(), r = t.memoizedState !== null, e === null ? r && (t.flags |= 8192) : e.memoizedState !== null !== r && (t.flags |= 8192), r ? n & 536870912 && !(t.flags & 128) && (H(t), t.subtreeFlags & 6 && (t.flags |= 8192)) : H(t), (n = t.updateQueue) !== null && h1(t, n.retryQueue), n = null, e !== null && e.memoizedState !== null && e.memoizedState.cachePool !== null && (n = e.memoizedState.cachePool.pool), r = null, t.memoizedState !== null && t.memoizedState.cachePool !== null && (r = t.memoizedState.cachePool.pool), r !== n && (t.flags |= 2048), e !== null && xe(gd), null;
			case 24: return n = null, e !== null && (n = e.memoizedState.cache), t.memoizedState.cache !== n && (t.flags |= 2048), vu(rd), H(t), null;
			case 25: return null;
			case 30: return t.flags |= 33554432, H(t), null;
		}
		throw Error(a(156, t.tag));
	}
	function v1(e, t) {
		switch (tu(t), t.tag) {
			case 1: return (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 3: return vu(rd), et(), (e = t.flags) & 65536 && !(e & 128) ? (t.flags = e & -65537 | 128, t) : null;
			case 26:
			case 27:
			case 5: return nt(t), null;
			case 31:
				if (t.memoizedState !== null) {
					if (cp(t), t.alternate === null) throw Error(a(340));
					du();
				}
				return (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 13:
				if (cp(t), (e = t.memoizedState) !== null && e.dehydrated !== null) {
					if (t.alternate === null) throw Error(a(340));
					du();
				}
				return (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 19: return dp(t), (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, (e = t.memoizedState) !== null && (e.rendering = null, e.tail = null), t.flags |= 4, t) : null;
			case 4: return et(), null;
			case 10: return vu(t.type), null;
			case 22:
			case 23: return cp(t), tp(), e !== null && xe(gd), (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 24: return vu(rd), null;
			default: return null;
		}
	}
	function y1(e, t) {
		switch (tu(t), t.tag) {
			case 3:
				vu(rd), et();
				break;
			case 26:
			case 27:
			case 5:
				nt(t);
				break;
			case 4:
				et();
				break;
			case 31:
				t.memoizedState !== null && cp(t);
				break;
			case 13:
				cp(t);
				break;
			case 19:
				dp(t);
				break;
			case 10:
				vu(t.type);
				break;
			case 22:
			case 23:
				cp(t), tp(), e !== null && xe(gd);
				break;
			case 24: vu(rd);
		}
	}
	function b1(e, t) {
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
	function x1(e, t, n) {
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
	function S1(e) {
		var t = e.updateQueue;
		if (t !== null) {
			var n = e.stateNode;
			try {
				Cf(t, n);
			} catch (t) {
				Z(e, e.return, t);
			}
		}
	}
	function C1(e, t, n) {
		n.props = xg(e.type, e.memoizedProps), n.state = e.memoizedState;
		try {
			n.componentWillUnmount();
		} catch (n) {
			Z(e, t, n);
		}
	}
	function w1(e, t) {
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
						var i = e.stateNode, a = _c(e.memoizedProps, i);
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
	function T1(e, t) {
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
	function E1(e, t) {
		if ((e.tag === 5 || e.tag === 27 || e.tag === 6) && e.alternate === null && t !== null) for (var n = 0; n < t.length; n++) b8(e.stateNode, t[n]);
	}
	function e0(e) {
		for (var t = e.return; t !== null && (r0(t) && b8(e.stateNode, t.stateNode), !n0(t));) t = t.return;
	}
	function t0(e) {
		for (var t = e.return; t !== null && (r0(t) && x8(e.stateNode, t.stateNode), !n0(t));) t = t.return;
	}
	function n0(e) {
		return e.tag === 5 || e.tag === 3 || e.tag === 27;
	}
	function r0(e) {
		return e && e.tag === 7 && e.stateNode !== null;
	}
	function i0(e) {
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
	function a0(e, t, n) {
		try {
			var r = e.stateNode;
			T6(r, e.type, n, t), r[wn] = t;
		} catch (t) {
			Z(e, e.return, t);
		}
	}
	function o0(e) {
		return e.tag === 5 || e.tag === 3 || e.tag === 26 || e.tag === 27 && hb(e.type) || e.tag === 4;
	}
	function s0(e) {
		e: for (;;) {
			for (; e.sibling === null;) {
				if (e.return === null || o0(e.return)) return null;
				e = e.return;
			}
			for (e.sibling.return = e.return, e = e.sibling; e.tag !== 5 && e.tag !== 6 && e.tag !== 18;) {
				if (e.tag === 27 && hb(e.type) || e.flags & 2 || e.child === null || e.tag === 4) continue e;
				e.child.return = e, e = e.child;
			}
			if (!(e.flags & 2)) return e.stateNode;
		}
	}
	function c0(e, t, n, r) {
		var i = e.tag;
		if (i === 5 || i === 6) i = e.stateNode, t ? (n.nodeType === 9 ? n.body : n.nodeName === "HTML" ? n.ownerDocument.body : n).insertBefore(i, t) : ((t = n.nodeType === 9 ? n.body : n.nodeName === "HTML" ? n.ownerDocument.body : n).appendChild(i), (n = n._reactRootContainer) != null || t.onclick !== null || (t.onclick = vi)), E1(e, r), L = !0;
		else if (i !== 4 && (i === 27 && (E1(e, r), r = null, hb(e.type) && (n = e.stateNode, t = null)), (e = e.child) !== null)) for (c0(e, t, n, r), e = e.sibling; e !== null;) c0(e, t, n, r), e = e.sibling;
	}
	function l0(e, t, n, r) {
		var i = e.tag;
		if (i === 5 || i === 6) i = e.stateNode, t ? n.insertBefore(i, t) : n.appendChild(i), E1(e, r), L = !0;
		else if (i !== 4 && (i === 27 && (E1(e, r), r = null, hb(e.type) && (n = e.stateNode)), (e = e.child) !== null)) for (l0(e, t, n, r), e = e.sibling; e !== null;) l0(e, t, n, r), e = e.sibling;
	}
	function u0(e) {
		var t = e.stateNode, n = e.memoizedProps;
		try {
			for (var r = e.type, i = t.attributes; i.length;) t.removeAttributeNode(i[0]);
			C6(t, r, n), t[Cn] = e, t[wn] = n;
		} catch (t) {
			Z(e, e.return, t);
		}
	}
	var d0 = !1, f0 = null;
	function p0(e) {
		(e.tag === 30 || e.subtreeFlags & 33554432) && (d0 = !0);
	}
	var m0 = null;
	function h0() {
		var e = m0;
		return m0 = null, e;
	}
	var g0 = 0;
	function _0(e, t, n, r, i) {
		return g0 = 0, v0(e.child, t, n, r, i);
	}
	function v0(e, t, n, r, i) {
		for (var a = !1; e !== null;) {
			if (e.tag === 5) {
				var o = e.stateNode;
				if (r !== null) {
					var s = xb(o);
					r.push(s), s.view && (a = !0);
				} else a || xb(o).view && (a = !0);
				d0 = !0, vb(o, g0 === 0 ? t : t + "_" + g0, n), g0++;
			} else e.tag === 22 && e.memoizedState !== null || e.tag === 30 && i || v0(e.child, t, n, r, i) && (a = !0);
			e = e.sibling;
		}
		return a;
	}
	function y0(e, t) {
		for (; e !== null;) e.tag === 5 ? yb(e.stateNode, e.memoizedProps) : e.tag === 22 && e.memoizedState !== null || e.tag === 30 && t || y0(e.child, t), e = e.sibling;
	}
	function b0(e) {
		if (e.subtreeFlags & 18874368) for (e = e.child; e !== null;) {
			if ((e.tag !== 22 || e.memoizedState === null) && (b0(e), e.tag === 30 && e.flags & 18874368 && e.stateNode.paired)) {
				var t = e.memoizedProps;
				if (t.name == null || t.name === "auto") throw Error(a(544));
				var n = t.name;
				(t = yc(t.default, t.share)) !== "none" && (_0(e, n, t, null, !1) || y0(e.child, !1));
			}
			e = e.sibling;
		}
	}
	function x0(e, t) {
		if (e.tag === 30) {
			var n = e.stateNode, r = e.memoizedProps, i = _c(r, n), a = yc(r.default, n.paired ? r.share : r.enter);
			a === "none" ? b0(e) : _0(e, i, a, null, !1) ? (b0(e), n.paired || t || r4(e, r.onEnter)) : y0(e.child, !1);
		} else if (e.subtreeFlags & 33554432) for (e = e.child; e !== null;) x0(e, t), e = e.sibling;
		else b0(e);
	}
	function S0(e) {
		if (f0 !== null && f0.size !== 0) {
			var t = f0;
			if (e.subtreeFlags & 18874368) for (e = e.child; e !== null;) {
				if (e.tag !== 22 || e.memoizedState === null) {
					if (e.tag === 30 && e.flags & 18874368) {
						var n = e.memoizedProps, r = n.name;
						if (r != null && r !== "auto") {
							var i = t.get(r);
							if (i !== void 0) {
								var a = yc(n.default, n.share);
								if (a !== "none" && (_0(e, r, a, null, !1) ? (a = e.stateNode, i.paired = a, a.paired = i, r4(e, n.onShare)) : y0(e.child, !1)), t.delete(r), t.size === 0) break;
							}
						}
					}
					S0(e);
				}
				e = e.sibling;
			}
		}
	}
	function C0(e) {
		if (e.tag === 30) {
			var t = e.memoizedProps, n = _c(t, e.stateNode), r = f0 === null ? void 0 : f0.get(n), i = yc(t.default, r === void 0 ? t.exit : t.share);
			i !== "none" && (_0(e, n, i, null, !1) ? r === void 0 ? r4(e, t.onExit) : (i = e.stateNode, r.paired = i, i.paired = r, f0.delete(n), r4(e, t.onShare)) : y0(e.child, !1)), f0 !== null && S0(e);
		} else if (e.subtreeFlags & 33554432) for (e = e.child; e !== null;) C0(e), e = e.sibling;
		else f0 !== null && S0(e);
	}
	function w0(e) {
		for (e = e.child; e !== null;) {
			if (e.tag === 30) {
				var t = e.memoizedProps, n = _c(t, e.stateNode);
				t = yc(t.default, t.update), e.flags &= -5, t !== "none" && _0(e, n, t, e.memoizedState = [], !1);
			} else e.subtreeFlags & 33554432 && w0(e);
			e = e.sibling;
		}
	}
	function T0(e) {
		if (e.subtreeFlags & 18874368) for (e = e.child; e !== null;) {
			if (e.tag !== 22 || e.memoizedState === null) {
				if (e.tag === 30 && e.flags & 18874368) {
					var t = e.stateNode;
					t.paired !== null && (t.paired = null, y0(e.child, !1));
				}
				T0(e);
			}
			e = e.sibling;
		}
	}
	function E0(e) {
		if (e.tag === 30) e.stateNode.paired = null, y0(e.child, !1), T0(e);
		else if (e.subtreeFlags & 33554432) for (e = e.child; e !== null;) E0(e), e = e.sibling;
		else T0(e);
	}
	function ev(e) {
		for (e = e.child; e !== null;) e.tag === 30 ? y0(e.child, !1) : e.subtreeFlags & 33554432 && ev(e), e = e.sibling;
	}
	function tv(e, t, n, r, i, a, o) {
		for (var s = !1; t !== null;) {
			if (t.tag === 5) {
				var c = t.stateNode;
				if (a !== null && g0 < a.length) {
					var l = a[g0], u = xb(c);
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
				e.flags & 4 && vb(c, g0 === 0 ? n : n + "_" + g0, i), s && e.flags & 4 || (m0 === null && (m0 = []), m0.push(c, g0 === 0 ? r : r + "_" + g0, t.memoizedProps)), g0++;
			} else (t.tag !== 22 || t.memoizedState === null) && (t.tag === 30 && o ? e.flags |= t.flags & 32 : tv(e, t.child, n, r, i, a, o) && (s = !0));
			t = t.sibling;
		}
		return s;
	}
	function nv(e, t) {
		for (e = e.child; e !== null;) {
			if (e.tag === 30) {
				var n = e.memoizedProps, r = e.stateNode, i = _c(n, r), a = yc(n.default, n.update);
				if (t) {
					r = r.clones;
					var o = r === null ? null : r.map(Sb);
				} else o = e.memoizedState, e.memoizedState = null;
				r = e;
				var s = e.child;
				g0 = 0, i = tv(r, s, i, i, a, o, !1), e.flags & 4 && i && (t || r4(e, n.onUpdate));
			} else e.subtreeFlags & 33554432 && nv(e, t);
			e = e.sibling;
		}
	}
	var rv = !1, U = !1, iv = !1, av = !1, ov = typeof WeakSet == "function" ? WeakSet : Set, sv = null, cv = !1, lv = !1, uv = !1, dv = !1;
	function fv(e, t, n) {
		if (e = e.containerInfo, tb = T5, e = bs(e), xs(e)) {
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
		}, T5 = !1, n = (n & 335544064) === n, sv = t, t = n ? 9270 : 1024; sv !== null;) {
			if (e = sv, n && (r = e.deletions) !== null) for (a = 0; a < r.length; a++) n && C0(r[a]);
			if (e.alternate === null && e.flags & 2) n && p0(e), pv(n);
			else {
				if (e.tag === 22) {
					if (r = e.alternate, e.memoizedState !== null) {
						r !== null && r.memoizedState === null && n && C0(r), pv(n);
						continue;
					}
					if (r !== null && r.memoizedState !== null) {
						n && p0(e), pv(n);
						continue;
					}
				}
				r = e.child, (e.subtreeFlags & t) !== 0 && r !== null ? (r.return = e, sv = r) : (n && w0(e), pv(n));
			}
		}
		f0 = null;
	}
	function pv(e) {
		for (; sv !== null;) {
			var t = sv, n = e, r = t.alternate, i = t.flags;
			switch (t.tag) {
				case 0:
				case 11:
				case 15: break;
				case 1:
					if (i & 1024 && r !== null) {
						n = void 0, i = r.memoizedProps, r = r.memoizedState;
						var o = t.stateNode;
						try {
							var s = xg(t.type, i);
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
					n && r !== null && (n = _c(r.memoizedProps, r.stateNode), i = t.memoizedProps, (i = yc(i.default, i.update)) !== "none" && _0(r, n, i, r.memoizedState = [], !0));
					break;
				default: if (i & 1024) throw Error(a(163));
			}
			if ((r = t.sibling) !== null) {
				r.return = t.return, sv = r;
				break;
			}
			sv = t.return;
		}
	}
	function mv(e, t, n) {
		var r = n.flags;
		switch (n.tag) {
			case 0:
			case 11:
			case 15:
				oy(e, n), r & 4 && b1(5, n);
				break;
			case 1:
				if (oy(e, n), r & 4) {
					if (e = n.stateNode, t === null) try {
						e.componentDidMount();
					} catch (e) {
						Z(n, n.return, e);
					}
					else {
						var i = xg(n.type, t.memoizedProps);
						t = t.memoizedState;
						try {
							e.componentDidUpdate(i, t, e.__reactInternalSnapshotBeforeUpdate);
						} catch (e) {
							Z(n, n.return, e);
						}
					}
				}
				r & 64 && S1(n), r & 512 && w1(n, n.return);
				break;
			case 3:
				if (oy(e, n), r & 64 && (e = n.updateQueue) !== null) {
					if (t = null, n.child !== null) switch (n.child.tag) {
						case 27:
						case 5:
						case 1: t = n.child.stateNode;
					}
					try {
						Cf(e, t);
					} catch (e) {
						Z(n, n.return, e);
					}
				}
				break;
			case 27: t === null && r & 4 && u0(n);
			case 26:
			case 5:
				oy(e, n), t === null && r & 4 && i0(n), r & 512 && w1(n, n.return);
				break;
			case 12:
				oy(e, n);
				break;
			case 31:
				oy(e, n), r & 4 && Sv(e, n);
				break;
			case 13:
				oy(e, n), r & 4 && Cv(e, n), r & 64 && (e = n.memoizedState) !== null && (e = e.dehydrated) !== null && (n = p3.bind(null, n), tx(e, n));
				break;
			case 22:
				if (!(r = n.memoizedState !== null || rv)) {
					var a = t !== null && t.memoizedState !== null || U;
					t = rv, i = U, rv = r, (U = a) && !i ? (r = 2, n.subtreeFlags & 8772 && (r |= 1), cy(e, n, r)) : oy(e, n), rv = t, U = i;
				}
				break;
			case 30:
				oy(e, n), r & 512 && w1(n, n.return);
				break;
			case 7: r & 512 && w1(n, n.return);
			default: oy(e, n);
		}
	}
	function hv(e, t) {
		for (e = e.child; e !== null;) gv(e, t), e = e.sibling;
	}
	function gv(e, t) {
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
				_v(e, t);
				break;
			case 6:
				try {
					e.stateNode.nodeValue = t ? "" : e.memoizedProps, L = !0;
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
				e.memoizedState === null && hv(e, t);
				break;
			default: hv(e, t);
		}
	}
	function _v(e, t) {
		if (e.subtreeFlags & 67108864) for (e = e.child; e !== null;) {
			e: {
				var n = e, r = t;
				switch (n.tag) {
					case 4:
						gv(n, r);
						break e;
					case 22:
						n.memoizedState === null && _v(n, r);
						break e;
					default: _v(n, r);
				}
			}
			e = e.sibling;
		}
	}
	function vv(e) {
		var t = e.alternate;
		t !== null && (e.alternate = null, vv(t)), e.child = null, e.deletions = null, e.sibling = null, e.tag === 5 && (t = e.stateNode) !== null && ar(t), e.stateNode = null, e.return = null, e.dependencies = null, e.memoizedProps = null, e.memoizedState = null, e.pendingProps = null, e.stateNode = null, e.updateQueue = null;
	}
	var W = null, yv = !1;
	function bv(e, t, n) {
		for (n = n.child; n !== null;) xv(e, t, n), n = n.sibling;
	}
	function xv(e, t, n) {
		if (Ct && typeof Ct.onCommitFiberUnmount == "function") try {
			Ct.onCommitFiberUnmount(St, n);
		} catch {}
		switch (n.tag) {
			case 26:
				U || T1(n, t), bv(e, t, n), n.memoizedState ? n.memoizedState.count-- : n.stateNode && !U && (n = n.stateNode).parentNode.removeChild(n);
				break;
			case 27:
				U || T1(n, t), t0(n);
				var r = W, i = yv;
				hb(n.type) && (W = n.stateNode, yv = !1), bv(e, t, n), cx(n.stateNode, n.type, n.memoizedProps), W = r, yv = i;
				break;
			case 5: U || T1(n, t), t0(n);
			case 6:
				if (n.tag === 6 && t0(n), r = W, i = yv, W = null, bv(e, t, n), W = r, yv = i, W !== null) {
					if (yv) try {
						(W.nodeType === 9 ? W.body : W.nodeName === "HTML" ? W.ownerDocument.body : W).removeChild(n.stateNode), L = !0;
					} catch (e) {
						Z(n, t, e);
					}
					else try {
						W.removeChild(n.stateNode), L = !0;
					} catch (e) {
						Z(n, t, e);
					}
				}
				break;
			case 18:
				W !== null && (yv ? (e = W, gb(e.nodeType === 9 ? e.body : e.nodeName === "HTML" ? e.ownerDocument.body : e, n.stateNode), w7(e)) : gb(W, n.stateNode));
				break;
			case 4:
				r = W, i = yv, W = n.stateNode.containerInfo, yv = !0, bv(e, t, n), W = r, yv = i;
				break;
			case 0:
			case 11:
			case 14:
			case 15:
				x1(2, n, t), U || x1(4, n, t), bv(e, t, n);
				break;
			case 1:
				U || (T1(n, t), typeof (r = n.stateNode).componentWillUnmount == "function" && C1(n, t, r)), bv(e, t, n);
				break;
			case 21:
				bv(e, t, n);
				break;
			case 22:
				U = (r = U) || n.memoizedState !== null, bv(e, t, n), U = r;
				break;
			case 30:
				T1(n, t), bv(e, t, n);
				break;
			case 7:
				U || T1(n, t), bv(e, t, n);
				break;
			default: bv(e, t, n);
		}
	}
	function Sv(e, t) {
		if (t.memoizedState === null && (e = t.alternate) !== null && (e = e.memoizedState) !== null) {
			e = e.dehydrated;
			try {
				w7(e);
			} catch (e) {
				Z(t, t.return, e);
			}
		}
	}
	function Cv(e, t) {
		if (t.memoizedState === null && (e = t.alternate) !== null && (e = e.memoizedState) !== null && (e = e.dehydrated) !== null) try {
			w7(e);
		} catch (e) {
			Z(t, t.return, e);
		}
	}
	function wv(e) {
		switch (e.tag) {
			case 31:
			case 13:
			case 19:
				var t = e.stateNode;
				return t === null && (t = e.stateNode = new ov()), t;
			case 22: return e = e.stateNode, (t = e._retryCache) === null && (t = e._retryCache = new ov()), t;
			default: throw Error(a(435, e.tag));
		}
	}
	function Tv(e, t) {
		var n = wv(e);
		t.forEach(function(t) {
			if (!n.has(t)) {
				n.add(t);
				var r = m3.bind(null, e, t);
				t.then(r, r);
			}
		});
	}
	function Ev(e, t, n) {
		var r = t.deletions;
		if (r !== null) for (var i = 0; i < r.length; i++) {
			var o = r[i], s = e, c = t, l = c;
			e: for (; l !== null;) {
				switch (l.tag) {
					case 27:
						if (hb(l.type)) {
							W = l.stateNode, yv = !1;
							break e;
						}
						break;
					case 5:
						W = l.stateNode, yv = !1;
						break e;
					case 3:
					case 4:
						W = l.stateNode.containerInfo, yv = !0;
						break e;
				}
				l = l.return;
			}
			if (W === null) throw Error(a(160));
			xv(s, c, o), W = null, yv = !1, (s = o.alternate) !== null && (s.return = null), o.return = null;
		}
		if (t.subtreeFlags & 13886) for (t = t.child; t !== null;) ty(t, e, n), t = t.sibling;
	}
	var ey = null;
	function ty(e, t, n) {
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
				Ev(t, e, n), ny(e), i & 4 && (x1(3, e, e.return), b1(3, e), x1(5, e, e.return));
				break;
			case 1:
				Ev(t, e, n), ny(e), i & 512 && (U || r === null || T1(r, r.return)), i & 64 && rv && (e = e.updateQueue) !== null && (t = e.callbacks) !== null && (n = e.shared.hiddenCallbacks, e.shared.hiddenCallbacks = n === null ? t : n.concat(t));
				break;
			case 26:
				if (o = ey, Ev(t, e, n), ny(e), i & 512 && (U || r === null || T1(r, r.return)), i & 4) {
					if (i = r === null ? null : r.memoizedState, n = e.memoizedState, r === null) {
						if (n === null) {
							if (e.stateNode === null) {
								if (rv) e.stateNode = ob(e.type, e.memoizedProps, t.containerInfo, e);
								else {
									e: {
										t = e.type, n = e.memoizedProps, i = o.ownerDocument || o;
										t: switch (t) {
											case "title":
												(!(r = i.getElementsByTagName("title")[0]) || r[rr] || r[Cn] || r.namespaceURI === "http://www.w3.org/2000/svg" || r.hasAttribute("itemprop")) && (r = i.createElement(t), i.head.insertBefore(r, i.querySelector("head > title"))), C6(r, t, n), r[Cn] = e, ur(r), t = r;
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
										r[Cn] = e, ur(r), t = r;
									}
									e.stateNode = t;
								}
							} else rv || n5(o, e.type, e.stateNode);
						} else e.stateNode = Cx(o, n, e.memoizedProps);
					} else i === n ? n === null && e.stateNode !== null && a0(e, e.memoizedProps, r.memoizedProps) : (i === null ? (t = r.stateNode) === null || U || t.parentNode.removeChild(t) : i.count--, n === null ? rv || n5(o, e.type, e.stateNode) : Cx(o, n, e.memoizedProps));
				}
				break;
			case 27:
				Ev(t, e, n), ny(e), i & 512 && (U || r === null || T1(r, r.return)), r !== null && i & 4 && a0(e, e.memoizedProps, r.memoizedProps);
				break;
			case 5:
				if (o = iv, iv = !1, Ev(t, e, n), iv = o, ny(e), i & 512 && (U || r === null || T1(r, r.return)), e.flags & 32) {
					t = e.stateNode;
					try {
						ui(t, ""), L = !0;
					} catch (t) {
						Z(e, e.return, t);
					}
				}
				i & 4 && e.stateNode != null && (t = e.memoizedProps, a0(e, t, r === null ? t : r.memoizedProps)), i & 1024 && (av = !0);
				break;
			case 6:
				if (Ev(t, e, n), ny(e), i & 4) {
					if (e.stateNode === null) throw Error(a(162));
					t = e.memoizedProps, n = e.stateNode;
					try {
						n.nodeValue = t, L = !0;
					} catch (t) {
						Z(e, e.return, t);
					}
				}
				break;
			case 3:
				if (L = !1, e5 = null, o = ey, ey = fx(t.containerInfo), Ev(t, e, n), ey = o, ny(e), i & 4 && r !== null && r.memoizedState.isDehydrated) try {
					w7(t.containerInfo);
				} catch (t) {
					Z(e, e.return, t);
				}
				av && (av = !1, ry(e)), L = !1;
				break;
			case 4:
				i = iv, iv = rv, r = br(), o = ey, ey = fx(e.stateNode.containerInfo), Ev(t, e, n), ny(e), ey = o, L && lv && (uv = !0), L = r, iv = i;
				break;
			case 12:
				Ev(t, e, n), ny(e);
				break;
			case 31:
				Ev(t, e, n), ny(e), i & 4 && (t = e.updateQueue) !== null && (e.updateQueue = null, Tv(e, t));
				break;
			case 13:
				Ev(t, e, n), ny(e), e.child.flags & 8192 && e.memoizedState !== null != (r !== null && r.memoizedState !== null) && (f2 = pt()), i & 4 && (t = e.updateQueue) !== null && (e.updateQueue = null, Tv(e, t));
				break;
			case 22:
				o = e.memoizedState !== null, s = r !== null && r.memoizedState !== null;
				var c = rv, l = U, u = iv;
				rv = c || o, iv = u || o, U = l || s, Ev(t, e, n), U = l, iv = u, rv = c, ny(e), i & 8192 && (t = e.stateNode, t._visibility = o ? t._visibility & -2 : t._visibility | 1, !o || r === null || s || rv || U || (t = s || U, n = rv, r = U, rv = o || rv, U = t, sy(e, 2), rv = n, U = r), !o && iv || hv(e, o)), i & 4 && (t = e.updateQueue) !== null && (n = t.retryQueue) !== null && (t.retryQueue = null, Tv(e, n));
				break;
			case 19:
				Ev(t, e, n), ny(e), i & 4 && (t = e.updateQueue) !== null && (e.updateQueue = null, Tv(e, t));
				break;
			case 30:
				i & 512 && (U || r === null || T1(r, r.return)), i = br(), o = lv, s = (n & 335544064) === n, c = e.memoizedProps, lv = s && yc(c.default, c.update) !== "none", Ev(t, e, n), ny(e), s && r !== null && L && (e.flags |= 4), lv = o, L = i;
				break;
			case 21: break;
			case 7: i & 512 && (U || r === null || T1(r, r.return)), r && r.stateNode !== null && (r.stateNode._fragmentFiber = e);
			default: Ev(t, e, n), ny(e);
		}
	}
	function ny(e) {
		var t = e.flags;
		if (t & 2) {
			try {
				for (var n, r = e.return; r !== null;) {
					if (o0(r)) {
						n = r;
						break;
					}
					r = r.return;
				}
				r = null;
				for (var i = e.return; i !== null;) {
					if (r0(i)) {
						var o = i.stateNode;
						r === null ? r = [o] : r.push(o);
					}
					if (n0(i)) break;
					i = i.return;
				}
				var s = r;
				if (n == null) throw Error(a(160));
				switch (n.tag) {
					case 27:
						var c = n.stateNode;
						l0(e, s0(e), c, s);
						break;
					case 5:
						var l = n.stateNode;
						n.flags & 32 && (ui(l, ""), n.flags &= -33), l0(e, s0(e), l, s);
						break;
					case 3:
					case 4:
						var u = n.stateNode.containerInfo;
						c0(e, s0(e), u, s);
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
	function ry(e) {
		if (e.subtreeFlags & 1024) for (e = e.child; e !== null;) {
			var t = e;
			ry(t), t.tag === 5 && t.flags & 1024 && (t = t.stateNode, T5 = !0, t.reset(), T5 = !1), e = e.sibling;
		}
	}
	function iy(e, t) {
		if (t.subtreeFlags & 9270) for (t = t.child; t !== null;) ay(t, e), t = t.sibling;
		else nv(t, !1);
	}
	function ay(e, t) {
		var n = e.alternate;
		if (n === null) x0(e, !1);
		else switch (e.tag) {
			case 3:
				if (dv = cv = !1, h0(), iy(t, e), !cv && !uv) {
					if ((e = m0) !== null) for (var r = 0; r < e.length; r += 3) {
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
					})), dv = !0;
				}
				m0 = null;
				break;
			case 5:
				iy(t, e);
				break;
			case 4:
				r = cv, cv = !1, iy(t, e), cv && (uv = !0), cv = r;
				break;
			case 22:
				e.memoizedState === null && (n.memoizedState === null ? iy(t, e) : x0(e, !1));
				break;
			case 30:
				r = cv, i = h0(), cv = !1, iy(t, e), cv && (e.flags |= 4);
				var a = e.memoizedProps, o = e.stateNode;
				t = _c(a, o), o = _c(n.memoizedProps, o);
				var s = yc(a.default, a.update);
				s === "none" ? t = !1 : (a = n.memoizedState, n.memoizedState = null, n = e.child, g0 = 0, t = tv(e, n, t, o, s, a, !0), g0 !== (a === null ? 0 : a.length) && (e.flags |= 32)), e.flags & 4 && t ? (r4(e, e.memoizedProps.onUpdate), m0 = i) : i !== null && (i.push.apply(i, m0), m0 = i), cv = e.flags & 32 ? !0 : r;
				break;
			default: iy(t, e);
		}
	}
	function oy(e, t) {
		if (t.subtreeFlags & 8772) for (t = t.child; t !== null;) mv(e, t.alternate, t), t = t.sibling;
	}
	function sy(e, t) {
		for (e = e.child; e !== null;) {
			var n = e, r = t;
			switch (n.tag) {
				case 0:
				case 11:
				case 14:
				case 15:
					x1(4, n, n.return), sy(n, r);
					break;
				case 1:
					T1(n, n.return);
					var i = n.stateNode;
					typeof i.componentWillUnmount == "function" && C1(n, n.return, i), sy(n, r);
					break;
				case 27: r & 2 && cx(n.stateNode, n.type, n.memoizedProps);
				case 5:
					T1(n, n.return), n.tag !== 5 && n.tag !== 27 || t0(n), sy(n, r);
					break;
				case 6:
					t0(n);
					break;
				case 26:
					T1(n, n.return), i = n.stateNode, n.memoizedState !== null || i === null || U || i.parentNode.removeChild(i), sy(n, r);
					break;
				case 22:
					n.memoizedState === null && sy(n, r);
					break;
				case 30:
					T1(n, n.return), sy(n, r);
					break;
				case 7: T1(n, n.return);
				default: sy(n, r);
			}
			e = e.sibling;
		}
	}
	function cy(e, t, n) {
		for (n = t.subtreeFlags & 8772 ? n : n & -2, t = t.child; t !== null;) {
			var r = t.alternate, i = e, a = t, o = a.flags, s = !!(n & 1);
			switch (a.tag) {
				case 0:
				case 11:
				case 15:
					cy(i, a, n), b1(4, a);
					break;
				case 1:
					if (cy(i, a, n), r = a, typeof (i = r.stateNode).componentDidMount == "function") try {
						i.componentDidMount();
					} catch (e) {
						Z(r, r.return, e);
					}
					if (r = a, (i = r.updateQueue) !== null) {
						var c = r.stateNode;
						try {
							var l = i.shared.hiddenCallbacks;
							if (l !== null) for (i.shared.hiddenCallbacks = null, i = 0; i < l.length; i++) Sf(l[i], c);
						} catch (e) {
							Z(r, r.return, e);
						}
					}
					s && o & 64 && S1(a), w1(a, a.return);
					break;
				case 27: n & 2 && u0(a);
				case 5:
					a.tag !== 5 && a.tag !== 27 || e0(a), cy(i, a, n), s && r === null && o & 4 && i0(a), w1(a, a.return);
					break;
				case 6:
					e0(a);
					break;
				case 26:
					c = a.stateNode, a.memoizedState !== null || c === null || rv || n5(fx(c.ownerDocument), a.type, c), cy(i, a, n), s && r === null && o & 4 && i0(a), w1(a, a.return);
					break;
				case 12:
					cy(i, a, n);
					break;
				case 31:
					cy(i, a, n), s && o & 4 && Sv(i, a);
					break;
				case 13:
					cy(i, a, n), s && o & 4 && Cv(i, a);
					break;
				case 22:
					a.memoizedState === null && cy(i, a, n), w1(a, a.return);
					break;
				case 30:
					cy(i, a, n), w1(a, a.return);
					break;
				case 7: w1(a, a.return);
				default: cy(i, a, n);
			}
			t = t.sibling;
		}
	}
	function ly(e, t) {
		var n = null;
		e !== null && e.memoizedState !== null && e.memoizedState.cachePool !== null && (n = e.memoizedState.cachePool.pool), e = null, t.memoizedState !== null && t.memoizedState.cachePool !== null && (e = t.memoizedState.cachePool.pool), e !== n && (e != null && e.refCount++, n != null && ad(n));
	}
	function uy(e, t) {
		e = null, t.alternate !== null && (e = t.alternate.memoizedState.cache), (t = t.memoizedState.cache) !== e && (t.refCount++, e != null && ad(e));
	}
	function dy(e, t, n, r) {
		var i = (n & 335544064) === n;
		if (t.subtreeFlags & (i ? 10262 : 10256)) for (t = t.child; t !== null;) fy(e, t, n, r), t = t.sibling;
		else i && ev(t);
	}
	function fy(e, t, n, r) {
		var i = (n & 335544064) === n;
		i && t.alternate === null && t.return !== null && t.return.alternate !== null && E0(t);
		var a = t.flags;
		switch (t.tag) {
			case 0:
			case 11:
			case 15:
				dy(e, t, n, r), a & 2048 && b1(9, t);
				break;
			case 1:
				dy(e, t, n, r);
				break;
			case 3:
				dy(e, t, n, r), i && dv && (e = e.containerInfo, (e = e.nodeType === 9 ? e.body : e.nodeName === "HTML" ? e.ownerDocument.body : e).style.viewTransitionName === "root" && (e.style.viewTransitionName = ""), (e = e.ownerDocument.documentElement) !== null && e.style.viewTransitionName === "none" && (e.style.viewTransitionName = "")), a & 2048 && (a = null, t.alternate !== null && (a = t.alternate.memoizedState.cache), (t = t.memoizedState.cache) !== a && (t.refCount++, a != null && ad(a)));
				break;
			case 12:
				if (a & 2048) {
					dy(e, t, n, r), a = t.stateNode;
					try {
						var o = t.memoizedProps, s = o.id, c = o.onPostCommit;
						typeof c == "function" && c(s, t.alternate === null ? "mount" : "update", a.passiveEffectDuration, -0);
					} catch (e) {
						Z(t, t.return, e);
					}
				} else dy(e, t, n, r);
				break;
			case 31:
			case 13:
				dy(e, t, n, r);
				break;
			case 23: break;
			case 22:
				o = t.stateNode, s = t.alternate, t.memoizedState === null ? (i && s !== null && s.memoizedState !== null && E0(t), o._visibility & 2 ? dy(e, t, n, r) : (o._visibility |= 2, py(e, t, n, r, !!(t.subtreeFlags & 10256) || !1))) : (i && s !== null && s.memoizedState === null && E0(s), o._visibility & 2 ? dy(e, t, n, r) : my(e, t)), a & 2048 && ly(s, t);
				break;
			case 24:
				dy(e, t, n, r), a & 2048 && uy(t.alternate, t);
				break;
			case 30:
				i && (a = t.alternate) !== null && (y0(a.child, !0), y0(t.child, !0)), dy(e, t, n, r);
				break;
			default: dy(e, t, n, r);
		}
	}
	function py(e, t, n, r, i) {
		for (i &&= !!(t.subtreeFlags & 10256) || !1, t = t.child; t !== null;) {
			var a = e, o = t, s = n, c = r, l = o.flags;
			switch (o.tag) {
				case 0:
				case 11:
				case 15:
					py(a, o, s, c, i), b1(8, o);
					break;
				case 23: break;
				case 22:
					var u = o.stateNode;
					o.memoizedState === null ? (u._visibility |= 2, py(a, o, s, c, i)) : u._visibility & 2 ? py(a, o, s, c, i) : my(a, o), i && l & 2048 && ly(o.alternate, o);
					break;
				case 24:
					py(a, o, s, c, i), i && l & 2048 && uy(o.alternate, o);
					break;
				default: py(a, o, s, c, i);
			}
			t = t.sibling;
		}
	}
	function my(e, t) {
		if (t.subtreeFlags & 10256) for (t = t.child; t !== null;) {
			var n = e, r = t, i = r.flags;
			switch (r.tag) {
				case 22:
					my(n, r), i & 2048 && ly(r.alternate, r);
					break;
				case 24:
					my(n, r), i & 2048 && uy(r.alternate, r);
					break;
				default: my(n, r);
			}
			t = t.sibling;
		}
	}
	var hy = 8192;
	function gy(e, t, n) {
		if (e.subtreeFlags & hy) for (e = e.child; e !== null;) _y(e, t, n), e = e.sibling;
	}
	function _y(e, t, n) {
		switch (e.tag) {
			case 26:
				gy(e, t, n), e.flags & hy && (e.memoizedState === null ? (e = e.stateNode, (t & 335544128) === t && s5(n, e)) : c5(n, ey, e.memoizedState, e.memoizedProps));
				break;
			case 5:
				gy(e, t, n), e.flags & hy && (e = e.stateNode, (t & 335544128) === t && s5(n, e));
				break;
			case 3:
			case 4:
				var r = ey;
				ey = fx(e.stateNode.containerInfo), gy(e, t, n), ey = r;
				break;
			case 22:
				e.memoizedState === null && ((r = e.alternate) !== null && r.memoizedState !== null ? (r = hy, hy = 16777216, gy(e, t, n), hy = r) : gy(e, t, n));
				break;
			case 30:
				if ((e.flags & hy) !== 0 && (r = e.memoizedProps.name) != null && r !== "auto") {
					var i = e.stateNode;
					i.paired = null, f0 === null && (f0 = /* @__PURE__ */ new Map()), f0.set(r, i);
				}
				gy(e, t, n);
				break;
			default: gy(e, t, n);
		}
	}
	function vy(e) {
		var t = e.alternate;
		if (t !== null && (e = t.child) !== null) {
			t.child = null;
			do
				t = e.sibling, e.sibling = null, e = t;
			while (e !== null);
		}
	}
	function yy(e) {
		var t = e.deletions;
		if (e.flags & 16) {
			if (t !== null) for (var n = 0; n < t.length; n++) {
				var r = t[n];
				sv = r, Sy(r, e);
			}
			vy(e);
		}
		if (e.subtreeFlags & 10256) for (e = e.child; e !== null;) by(e), e = e.sibling;
	}
	function by(e) {
		switch (e.tag) {
			case 0:
			case 11:
			case 15:
				yy(e), e.flags & 2048 && x1(9, e, e.return);
				break;
			case 3:
			case 12:
				yy(e);
				break;
			case 22:
				var t = e.stateNode;
				e.memoizedState !== null && t._visibility & 2 && (e.return === null || e.return.tag !== 13) ? (t._visibility &= -3, xy(e)) : yy(e);
				break;
			default: yy(e);
		}
	}
	function xy(e) {
		var t = e.deletions;
		if (e.flags & 16) {
			if (t !== null) for (var n = 0; n < t.length; n++) {
				var r = t[n];
				sv = r, Sy(r, e);
			}
			vy(e);
		}
		for (e = e.child; e !== null;) {
			switch ((t = e).tag) {
				case 0:
				case 11:
				case 15:
					x1(8, t, t.return), xy(t);
					break;
				case 22:
					(n = t.stateNode)._visibility & 2 && (n._visibility &= -3, xy(t));
					break;
				default: xy(t);
			}
			e = e.sibling;
		}
	}
	function Sy(e, t) {
		for (; sv !== null;) {
			var n = sv;
			switch (n.tag) {
				case 0:
				case 11:
				case 15:
					x1(8, n, t);
					break;
				case 23:
				case 22:
					if (n.memoizedState !== null && n.memoizedState.cachePool !== null) {
						var r = n.memoizedState.cachePool.pool;
						r != null && r.refCount++;
					}
					break;
				case 24: ad(n.memoizedState.cache);
			}
			if ((r = n.child) !== null) r.return = n, sv = r;
			else for (n = e; sv !== null;) {
				r = sv;
				var i = r.sibling, a = r.return;
				if (vv(r), r === n) {
					sv = null;
					break;
				}
				if (i !== null) {
					i.return = a, sv = i;
					break;
				}
				sv = a;
			}
		}
	}
	var Cy = {
		getCacheForType: function(e) {
			var t = wu(rd), n = t.data.get(e);
			return n === void 0 && (n = e(), t.data.set(e, n)), n;
		},
		cacheSignal: function() {
			return wu(rd).controller.signal;
		}
	}, wy = typeof WeakMap == "function" ? WeakMap : Map, G = 0, K = null, q = null, J = 0, Y = 0, Ty = null, Ey = !1, e2 = !1, t2 = !1, n2 = 0, r2 = 0, i2 = 0, a2 = 0, o2 = 0, s2 = 0, c2 = 0, l2 = null, u2 = null, d2 = !1, f2 = 0, p2 = 0, m2 = 1e400, h2 = null, g2 = null, X = 0, _2 = null, v2 = null, y2 = 0, b2 = 0, x2 = null, S2 = null, C2 = null, w2 = null, T2 = null, E2 = 0, e4 = null;
	function t4() {
		return G & 2 && J !== 0 ? J & -J : j.T === null ? bn() : t6();
	}
	function n4() {
		if (s2 === 0) {
			if (!(J & 536870912) || z) {
				var e = tn;
				!((tn <<= 1) & 3932160) && (tn = 262144), s2 = e;
			} else s2 = 536870912;
		}
		return (e = np.current) !== null && (e.flags |= 32), s2;
	}
	function r4(e, t) {
		if (t != null) {
			var n = e.stateNode, r = n.ref;
			r === null && (r = n.ref = e8(_c(e.memoizedProps, n))), w2 === null && (w2 = []), w2.push(t.bind(null, r));
		}
	}
	function i4(e, t, n) {
		(e === K && (Y === 2 || Y === 9) || e.cancelPendingCommit !== null) && (d4(e, 0), c4(e, J, s2, !1)), dn(e, n), G & 2 && e === K || (e === K && (!(G & 2) && (a2 |= n), r2 === 4 && c4(e, J, s2, !1)), x3(e));
	}
	function a4(e, t, n) {
		if (G & 6) throw Error(a(327));
		var r = !n && !(t & 127) && (t & e.expiredLanes) === 0 || on(e, t), i = r ? y4(e, t) : _4(e, t, !0), o = r;
		do {
			if (i === 0) {
				e2 && !r && c4(e, t, 0, !1);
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
							i = l2;
							var l = c.current.memoizedState.isDehydrated;
							if (l && (d4(c, s).flags |= 256), (s = _4(c, s, !1)) !== 2 && s !== 6) {
								if (t2 && !l) {
									c.errorRecoveryDisabledLanes |= o, a2 |= o, i = 4;
									break e;
								}
								o = u2, u2 = i, o !== null && (u2 === null ? u2 = o : u2.push.apply(u2, o));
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
							c4(r, t, s2, !Ey);
							break e;
						case 2:
							u2 = null;
							break;
						case 3:
						case 5: break;
						default: throw Error(a(329));
					}
					if ((t & 62914560) === t && (i = f2 + 300 - pt(), 10 < i)) {
						if (c4(r, t, s2, !Ey), an(r, 0, !0) !== 0) break e;
						y2 = t, r.timeoutHandle = lb(o4.bind(null, r, n, u2, h2, d2, t, s2, a2, c2, Ey, o, "Throttled", -0, 0), i);
						break e;
					}
					o4(r, n, u2, h2, d2, t, s2, a2, c2, Ey, o, null, -0, 0);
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
			unsuspend: vi
		}, f0 = null, _y(t, a, d), h && (m = d, h = e.containerInfo, (h = (h.nodeType === 9 ? h : h.ownerDocument).__reactViewTransition) != null && (m.count++, m.waitingForViewTransition = !0, m = f5.bind(m), h.finished.then(m, m))), m = (a & 62914560) === a ? f2 - pt() : (a & 4194048) === a ? p2 - pt() : 0, (m = u5(d, m)) !== null) ? (y2 = a, e.cancelPendingCommit = m(E4.bind(null, e, t, a, n, r, i, o, s, c, l, u, d, null, f, p)), c4(e, a, o, !l)) : E4(e, t, a, n, r, i, o, s, c, l, u, d);
	}
	function s4(e) {
		for (var t = e;;) {
			var n = t.tag;
			if ((n === 0 || n === 11 || n === 15) && t.flags & 16384 && (n = t.updateQueue) !== null && (n = n.stores) !== null) for (var r = 0; r < n.length; r++) {
				var i = n[r], a = i.getSnapshot;
				i = i.value;
				try {
					if (!ms(a(), i)) return !1;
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
		t = sn(e, t), t &= ~o2, t &= ~a2, e.suspendedLanes |= t, e.pingedLanes &= ~t, r && (e.warmLanes |= t), r = e.expirationTimes;
		for (var i = t; 0 < i;) {
			var a = 31 - Tt(i), o = 1 << a;
			r[a] = -1, i &= ~o;
		}
		n !== 0 && pn(e, n, t);
	}
	function l4() {
		return G & 6 ? !0 : (S3(0, !1), !1);
	}
	function u4() {
		if (q !== null) {
			if (Y === 0) var e = q.return;
			else e = q, gu = hu = null, rm(e), rf = null, af = 0, e = q;
			for (; e !== null;) y1(e.alternate, e), e = e.return;
			q = null;
		}
	}
	function d4(e, t) {
		var n = e.timeoutHandle;
		return n !== -1 && (e.timeoutHandle = -1, ub(n)), (n = e.cancelPendingCommit) !== null && (e.cancelPendingCommit = null, n()), y2 = 0, u4(), K = e, q = n = sl(e.current, null), J = t, Y = 0, Ty = null, Ey = !1, e2 = on(e, t), t2 = !1, c2 = s2 = o2 = a2 = i2 = r2 = 0, u2 = l2 = null, d2 = !1, n2 = sn(e, t), wc(), n;
	}
	function f4(e, t) {
		B = null, j.H = pg, t === bd || t === Sd ? (t = tf(), Y = 3) : t === xd ? (t = tf(), Y = 4) : Y = t === i_ ? 8 : typeof t == "object" && t && typeof t.then == "function" ? 6 : 1, Ty = t, q === null && (r2 = 1, Tg(e, hl(t, e.current)));
	}
	function p4() {
		var e = np.current;
		return e === null ? !0 : (J & 4194048) === J ? rp === null : (J & 62914560) === J || J & 536870912 ? e === rp : !1;
	}
	function m4() {
		var e = j.H;
		return j.H = pg, e === null ? pg : e;
	}
	function h4() {
		var e = j.A;
		return j.A = Cy, e;
	}
	function g4() {
		r2 = 4, Ey || (J & 4194048) !== J && np.current !== null || (e2 = !0), !(i2 & 0x7ffffff) && !(a2 & 0x7ffffff) || K === null || c4(K, J, s2, !1);
	}
	function _4(e, t, n) {
		var r = G;
		G |= 2;
		var i = m4(), a = h4();
		(K !== e || J !== t) && (h2 = null, d4(e, t)), t = !1;
		var o = r2;
		e: do
			try {
				if (Y !== 0 && q !== null) {
					var s = q, c = Ty;
					switch (Y) {
						case 8:
							u4(), o = 6;
							break e;
						case 3:
						case 2:
						case 9:
						case 6:
							np.current === null && (t = !0);
							var l = Y;
							if (Y = 0, Ty = null, C4(e, s, c, l), n && e2) {
								o = 0;
								break e;
							}
							break;
						default: l = Y, Y = 0, Ty = null, C4(e, s, c, l);
					}
				}
				v4(), o = r2;
				break;
			} catch (t) {
				f4(e, t);
			}
		while (1);
		return t && e.shellSuspendCounter++, gu = hu = null, G = r, j.H = i, j.A = a, q === null && (K = null, J = 0, wc()), o;
	}
	function v4() {
		for (; q !== null;) x4(q);
	}
	function y4(e, t) {
		var n = G;
		G |= 2;
		var r = m4(), i = h4();
		K !== e || J !== t ? (h2 = null, m2 = pt() + 500, d4(e, t)) : e2 = on(e, t);
		e: do
			try {
				if (Y !== 0 && q !== null) {
					t = q;
					var o = Ty;
					t: switch (Y) {
						case 1:
							Y = 0, Ty = null, C4(e, t, o, 1);
							break;
						case 2:
						case 9:
							if (wd(o)) {
								Y = 0, Ty = null, S4(t);
								break;
							}
							t = function() {
								Y !== 2 && Y !== 9 || K !== e || (Y = 7), x3(e);
							}, o.then(t, t);
							break e;
						case 3:
							Y = 7;
							break e;
						case 4:
							Y = 5;
							break e;
						case 7:
							wd(o) ? (Y = 0, Ty = null, S4(t)) : (Y = 0, Ty = null, C4(e, t, o, 7));
							break;
						case 5:
							var s = null;
							switch (q.tag) {
								case 26: s = q.memoizedState;
								case 5:
								case 27:
									var c = q;
									if (s ? a5(s) : c.stateNode.complete) {
										Y = 0, Ty = null;
										var l = c.sibling;
										if (l !== null) q = l;
										else {
											var u = c.return;
											u === null ? q = null : (q = u, w4(u));
										}
										break t;
									}
							}
							Y = 0, Ty = null, C4(e, t, o, 5);
							break;
						case 6:
							Y = 0, Ty = null, C4(e, t, o, 6);
							break;
						case 8:
							u4(), r2 = 6;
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
		return gu = hu = null, j.H = r, j.A = i, G = n, q === null ? (K = null, J = 0, wc(), r2) : 0;
	}
	function b4() {
		for (; q !== null && !dt();) x4(q);
	}
	function x4(e) {
		var t = d1(e.alternate, e, n2);
		e.memoizedProps = e.pendingProps, t === null ? w4(e) : q = t;
	}
	function S4(e) {
		var t = e, n = t.alternate;
		switch (t.tag) {
			case 15:
			case 0:
				t = v_(n, t, t.pendingProps, t.type, void 0, J);
				break;
			case 11:
				t = v_(n, t, t.pendingProps, t.type.render, t.ref, J);
				break;
			case 5:
				rm(t);
				var r = t;
				r === ru && (z ? (lu(r), r.tag === 5 && r.stateNode != null && (R = r.stateNode)) : (lu(r), z = !0));
			default: y1(n, t), t = q = cl(t, n2), t = d1(n, t, n2);
		}
		e.memoizedProps = e.pendingProps, t === null ? w4(e) : q = t;
	}
	function C4(e, t, n, r) {
		gu = hu = null, rm(t), rf = null, af = 0;
		var i = t.return;
		try {
			if (r_(e, i, t, n, J)) {
				r2 = 1, Tg(e, hl(n, e.current)), q = null;
				return;
			}
		} catch (t) {
			if (i !== null) throw q = i, t;
			r2 = 1, Tg(e, hl(n, e.current)), q = null;
			return;
		}
		t.flags & 32768 ? (z || r === 1 ? e = !0 : e2 || J & 536870912 ? e = !1 : (Ey = e = !0, (r === 2 || r === 9 || r === 3 || r === 6) && (r = np.current) !== null && r.tag === 13 && (r.flags |= 16384)), T4(t, e)) : w4(t);
	}
	function w4(e) {
		var t = e;
		do {
			if (t.flags & 32768) {
				T4(t, Ey);
				return;
			}
			e = t.return;
			var n = _1(t.alternate, t, n2);
			if (n !== null) {
				q = n;
				return;
			}
			if ((t = t.sibling) !== null) {
				q = t;
				return;
			}
			q = t = e;
		} while (t !== null);
		r2 === 0 && (r2 = 5);
	}
	function T4(e, t) {
		do {
			var n = v1(e.alternate, e);
			if (n !== null) {
				n.flags &= 32767, q = n;
				return;
			}
			if ((n = e.return) !== null && (n.flags |= 32768, n.subtreeFlags = 0, n.deletions = null), !t && (e = e.sibling) !== null) {
				q = e;
				return;
			}
			q = e = n;
		} while (e !== null);
		r2 = 6, q = null;
	}
	function E4(e, t, n, r, i, o, s, c, l, u, d, f) {
		e.cancelPendingCommit = null;
		do
			s3();
		while (X !== 0);
		if (G & 6) throw Error(a(327));
		if (t !== null) {
			if (t === e.current) throw Error(a(177));
			e === K && (q = K = null, J = 0), v2 = t, _2 = e, y2 = n, x2 = i, S2 = r, e3(e, t, n, s, c, l, f);
		}
	}
	function e3(e, t, n, r, i, a, o) {
		var s = t.lanes | t.childLanes;
		if (b2 = s, s |= Cc, fn(e, n, s, r, i, a), w2 = null, (n & 335544064) === n ? (T2 = function(e) {
			var t = e.transitionTypes;
			return e.transitionTypes = null, t;
		}(e), r = 10262) : (T2 = null, r = 10256), (t.subtreeFlags & r) !== 0 || (t.flags & r) !== 0 ? (e.callbackNode = null, e.callbackPriority = 0, function(e, t) {
			return F(e, t);
		}(_t, function() {
			return c3(), null;
		})) : (e.callbackNode = null, e.callbackPriority = 0), d0 = !1, r = !!(t.flags & 13878), t.subtreeFlags & 13878 || r) {
			r = j.T, j.T = null, i = M.p, M.p = 2, a = G, G |= 4;
			try {
				fv(e, t, n);
			} finally {
				G = a, M.p = i, j.T = r;
			}
		}
		X = 1, d0 ? C2 = Tb(o, e.containerInfo, T2, r3, i3, n3, a3, c3, t3, null, null) : (r3(), i3(), a3());
	}
	function t3(e) {
		X !== 0 && (0, _2.onRecoverableError)(e, { componentStack: null });
	}
	function n3() {
		X === 3 && (X = 0, ay(v2, _2), X = 4);
	}
	function r3() {
		if (X === 1) {
			X = 0;
			var e = _2, t = v2, n = y2, r = !!(t.flags & 13878);
			if (t.subtreeFlags & 13878 || r) {
				r = j.T, j.T = null;
				var i = M.p;
				M.p = 2;
				var a = G;
				G |= 4;
				try {
					lv = uv = !1, ty(t, e, n), n = nb;
					var o = bs(e.containerInfo), s = n.focusedElem, c = n.selectionRange;
					if (o !== s && s && s.ownerDocument && ys(s.ownerDocument.documentElement, s)) {
						if (c !== null && xs(s)) {
							var l = c.start, u = c.end;
							if (u === void 0 && (u = l), "selectionStart" in s) s.selectionStart = l, s.selectionEnd = Math.min(u, s.value.length);
							else {
								var d = s.ownerDocument || document, f = d && d.defaultView || window;
								if (f.getSelection) {
									var p = f.getSelection(), m = s.textContent.length, h = Math.min(c.start, m), g = c.end === void 0 ? h : Math.min(c.end, m);
									!p.extend && h > g && (o = g, g = h, h = o);
									var _ = vs(s, h), v = vs(s, g);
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
					G = a, M.p = i, j.T = r;
				}
			}
			e.current = t, X = 2;
		}
	}
	function i3() {
		if (X === 2) {
			X = 0;
			var e = _2, t = v2, n = !!(t.flags & 8772);
			if (t.subtreeFlags & 8772 || n) {
				n = j.T, j.T = null;
				var r = M.p;
				M.p = 2;
				var i = G;
				G |= 4;
				try {
					mv(e, t.alternate, t);
				} finally {
					G = i, M.p = r, j.T = n;
				}
			}
			X = 3;
		}
	}
	function a3() {
		if (X === 4 || X === 3) {
			X = 0;
			var e = C2;
			C2 = null, ft();
			var t = _2, n = v2, r = y2, i = S2, a = (r & 335544064) === r ? 10262 : 10256;
			if ((n.subtreeFlags & a) !== 0 || (n.flags & a) !== 0 ? X = 5 : (X = 0, v2 = _2 = null, o3(t, t.pendingLanes)), (a = t.pendingLanes) === 0 && (g2 = null), yn(r), n = n.stateNode, Ct && typeof Ct.onCommitFiberRoot == "function") try {
				Ct.onCommitFiberRoot(St, n, void 0, (n.current.flags & 128) == 128);
			} catch {}
			if (i !== null) {
				n = j.T, a = M.p, M.p = 2, j.T = null;
				try {
					for (var o = t.onRecoverableError, s = 0; s < i.length; s++) {
						var c = i[s];
						o(c.value, { componentStack: c.stack });
					}
				} finally {
					j.T = n, M.p = a;
				}
			}
			if (i = w2, o = T2, T2 = null, i !== null && (w2 = null, o === null && (o = []), e !== null)) for (c = 0; c < i.length; c++) (n = (0, i[c])(o)) !== void 0 && e.finished.finally(n);
			y2 & 3 && s3(), x3(t), a = t.pendingLanes, r & 261930 && a & 42 ? t === e4 ? E2++ : (E2 = 0, e4 = t) : (E2 = 0, e4 = null), S3(0, !1);
		}
	}
	function o3(e, t) {
		(e.pooledCacheLanes &= t) === 0 && (t = e.pooledCache) != null && (e.pooledCache = null, ad(t));
	}
	function s3() {
		return C2 !== null && (C2.skipTransition(), C2 = null), r3(), i3(), a3(), c3();
	}
	function c3() {
		if (X !== 5) return !1;
		var e = _2, t = b2;
		b2 = 0;
		var n = yn(y2), r = j.T, i = M.p;
		try {
			M.p = 32 > n ? 32 : n, j.T = null, n = x2, x2 = null;
			var o = _2, s = y2;
			if (X = 0, v2 = _2 = null, y2 = 0, G & 6) throw Error(a(331));
			var c = G;
			if (G |= 4, by(o.current), fy(o, o.current, s, n), G = c, S3(0, !1), Ct && typeof Ct.onPostCommitFiberRoot == "function") try {
				Ct.onPostCommitFiberRoot(St, o);
			} catch {}
			return !0;
		} finally {
			M.p = i, j.T = r, o3(e, t);
		}
	}
	function l3(e, t, n) {
		t = hl(n, t), t = e_(e.stateNode, t, 2), (e = gf(e, t, 2)) !== null && (dn(e, 2), x3(e));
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
				if (typeof t.type.getDerivedStateFromError == "function" || typeof r.componentDidCatch == "function" && (g2 === null || !g2.has(r))) {
					e = hl(n, e), n = t_(2), (r = gf(t, n, 2)) !== null && (n_(n, r, t, e), dn(r, 2), x3(r));
					break;
				}
			}
			t = t.return;
		}
	}
	function u3(e, t, n) {
		var r = e.pingCache;
		if (r === null) {
			r = e.pingCache = new wy();
			var i = /* @__PURE__ */ new Set();
			r.set(t, i);
		} else (i = r.get(t)) === void 0 && (i = /* @__PURE__ */ new Set(), r.set(t, i));
		i.has(n) || (t2 = !0, i.add(n), e = d3.bind(null, e, t, n), t.then(e, e));
	}
	function d3(e, t, n) {
		var r = e.pingCache;
		r !== null && r.delete(t), e.pingedLanes |= e.suspendedLanes & n, e.warmLanes &= ~n, K === e && (J & n) === n && (r2 === 4 || r2 === 3 && (J & 62914560) === J && 300 > pt() - f2 ? G & 2 ? o2 |= n : d4(e, 0) : o2 |= n, c2 === J && (c2 = 0)), x3(e);
	}
	function f3(e, t) {
		t === 0 && (t = ln()), (e = el(e, t)) !== null && (dn(e, t), x3(e));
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
			G & 6 ? F(ht, C3) : w3();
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
								a = (1 << 31 - Tt(42 | e) + 1) - 1, a &= i & ~(o & ~s), a = a & 0xc000095 ? a & 0xc000095 | 1 : a ? a | 2 : 0;
							}
							a !== 0 && (n = !0, e6(r, a));
						} else a = J, !((a = an(r, r === K ? a : 0, r.cancelPendingCommit !== null || r.timeoutHandle !== -1)) & 3) || on(r, a) || (n = !0, e6(r, a));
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
		for (var t = pt(), n = null, r = h3; r !== null;) {
			var i = r.next, a = T3(r, t);
			a === 0 ? (r.next = null, n === null ? h3 = i : n.next = i, i === null && (g3 = n)) : (n = r, (e !== 0 || a & 3) && (v3 = !0)), r = i;
		}
		X !== 0 && X !== 5 || S3(e, !1), b3 !== 0 && (b3 = 0);
	}
	function T3(e, t) {
		for (var n = e.suspendedLanes, r = e.pingedLanes, i = e.expirationTimes, a = e.pendingLanes & -62914561; 0 < a;) {
			var o = 31 - Tt(a), s = 1 << o, c = i[o];
			c === -1 ? ((s & n) === 0 || (s & r) !== 0) && (i[o] = cn(s, t)) : c <= t && (e.expiredLanes |= s), a &= ~s;
		}
		if (t = K, n = J, n = an(e, e === t ? n : 0, e.cancelPendingCommit !== null || e.timeoutHandle !== -1), r = e.callbackNode, n === 0 || e === t && (Y === 2 || Y === 9) || e.cancelPendingCommit !== null) return r !== null && r !== null && ut(r), e.callbackNode = null, e.callbackPriority = 0;
		if (!(n & 3) || on(e, n)) {
			if ((t = n & -n) === e.callbackPriority) return t;
			switch (r !== null && ut(r), yn(n)) {
				case 2:
				case 8:
					n = gt;
					break;
				case 32:
					n = _t;
					break;
				case 268435456:
					n = yt;
					break;
				default: n = _t;
			}
			return r = E3.bind(null, e), n = F(n, r), e.callbackPriority = t, e.callbackNode = n, t;
		}
		return r !== null && r !== null && ut(r), e.callbackPriority = 2, e.callbackNode = null, 2;
	}
	function E3(e, t) {
		if (X !== 0 && X !== 5) return e.callbackNode = null, e.callbackPriority = 0, null;
		var n = e.callbackNode;
		if (s3() && e.callbackNode !== n) return null;
		var r = J;
		return (r = an(e, e === K ? r : 0, e.cancelPendingCommit !== null || e.timeoutHandle !== -1)) === 0 ? null : (a4(e, r, t), T3(e, pt()), e.callbackNode != null && e.callbackNode === n ? E3.bind(null, e) : null);
	}
	function e6(e, t) {
		if (s3()) return null;
		a4(e, t, !0);
	}
	function t6() {
		if (b3 === 0) {
			var e = ud;
			e === 0 && (e = en, !((en <<= 1) & 261888) && (en = 256)), b3 = e;
		}
		return b3;
	}
	function n6(e) {
		return e == null || typeof e == "symbol" || typeof e == "boolean" ? null : typeof e == "function" ? e : _i(e);
	}
	function r6(e, t, n, r, i) {
		if (t === "submit" && n && n.stateNode === i) {
			var a = n6((i[wn] || null).action), o = r.submitter;
			o && (t = (t = o[wn] || null) ? n6(t.formAction) : o.getAttribute("formAction")) !== null && (a = t, o = null);
			var s = new fa("action", "action", null, r, i);
			e.push({
				event: s,
				listeners: [{
					instance: null,
					listener: function() {
						if (r.defaultPrevented) {
							if (b3 !== 0) {
								var e = new FormData(i, o);
								Eh(n, {
									pending: !0,
									data: e,
									method: i.method,
									action: a
								}, null, e);
							}
						} else typeof a == "function" && (s.preventDefault(), e = new FormData(i, o), Eh(n, {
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
	for (var i6 = 0; i6 < mc.length; i6++) {
		var a6 = mc[i6];
		hc(a6.toLowerCase(), "on" + (a6[0].toUpperCase() + a6.slice(1)));
	}
	hc(oc, "onAnimationEnd"), hc(sc, "onAnimationIteration"), hc(cc, "onAnimationStart"), hc("dblclick", "onDoubleClick"), hc("focusin", "onFocus"), hc("focusout", "onBlur"), hc(lc, "onTransitionRun"), hc(uc, "onTransitionStart"), hc(dc, "onTransitionCancel"), hc(fc, "onTransitionEnd"), hr("onMouseEnter", ["mouseout", "mouseover"]), hr("onMouseLeave", ["mouseout", "mouseover"]), hr("onPointerEnter", ["pointerout", "pointerover"]), hr("onPointerLeave", ["pointerout", "pointerover"]), mr("onChange", "change click focusin focusout input keydown keyup selectionchange".split(" ")), mr("onSelect", "focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" ")), mr("onBeforeInput", [
		"compositionend",
		"keypress",
		"textInput",
		"paste"
	]), mr("onCompositionEnd", "compositionend focusout keydown keypress keyup mousedown".split(" ")), mr("onCompositionStart", "compositionstart focusout keydown keypress keyup mousedown".split(" ")), mr("onCompositionUpdate", "compositionupdate focusout keydown keypress keyup mousedown".split(" "));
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
						bc(e);
					}
					i.currentTarget = null, a = c;
				}
				else for (o = 0; o < r.length; o++) {
					if (s = r[o], c = s.instance, l = s.currentTarget, s = s.listener, c !== a && i.isPropagationStopped()) break e;
					a = s, i.currentTarget = l;
					try {
						a(i);
					} catch (e) {
						bc(e);
					}
					i.currentTarget = null, a = c;
				}
			}
		}
	}
	function Q(e, t) {
		var n = t[En];
		n === void 0 && (n = t[En] = /* @__PURE__ */ new Set());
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
			e[u6] = !0, fr.forEach(function(t) {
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
		n = i.bind(null, t, n, e), i = void 0, !ta || t !== "touchstart" && t !== "touchmove" && t !== "wheel" || (i = !0), r ? i === void 0 ? e.addEventListener(t, n, !0) : e.addEventListener(t, n, {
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
					if ((s = or(c)) === null) return;
					if ((l = s.tag) === 5 || l === 6 || l === 26 || l === 27) {
						r = a = s;
						continue e;
					}
					c = c.parentNode;
				}
			}
			r = r.return;
		}
		Ti(function() {
			var r = a, i = bi(n), s = [];
			e: {
				var c = pc.get(e);
				if (c !== void 0) {
					var l = fa, u = e;
					switch (e) {
						case "keypress": if (sa(n) === 0) break e;
						case "keydown":
						case "keyup":
							l = ro;
							break;
						case "focusin":
							u = "focus", l = xa;
							break;
						case "focusout":
							u = "blur", l = xa;
							break;
						case "beforeblur":
						case "afterblur":
							l = xa;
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
							l = ya;
							break;
						case "drag":
						case "dragend":
						case "dragenter":
						case "dragexit":
						case "dragleave":
						case "dragover":
						case "dragstart":
						case "drop":
							l = ba;
							break;
						case "touchcancel":
						case "touchend":
						case "touchmove":
						case "touchstart":
							l = oo;
							break;
						case oc:
						case sc:
						case cc:
							l = Sa;
							break;
						case fc:
							l = so;
							break;
						case "scroll":
						case "scrollend":
							l = ma;
							break;
						case "wheel":
							l = co;
							break;
						case "copy":
						case "cut":
						case "paste":
							l = Ca;
							break;
						case "gotpointercapture":
						case "lostpointercapture":
						case "pointercancel":
						case "pointerdown":
						case "pointermove":
						case "pointerout":
						case "pointerover":
						case "pointerup":
							l = io;
							break;
						case "submit":
							l = ao;
							break;
						case "toggle":
						case "beforetoggle": l = lo;
					}
					var d = !!(t & 4), f = !d && (e === "scroll" || e === "scrollend"), p = d ? c === null ? null : c + "Capture" : c;
					d = [];
					for (var m = r, h; m !== null;) {
						var g = m;
						if (h = g.stateNode, (g = g.tag) !== 5 && g !== 26 && g !== 27 || h === null || p === null || (g = Ei(m, p)) != null && d.push(m6(m, g, h)), f) break;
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
					if (l = e === "mouseover" || e === "pointerover", c = e === "mouseout" || e === "pointerout", l && n !== yi && (u = n.relatedTarget || n.fromElement) && (or(u) || u[Tn])) break e;
					(c || l) && (u = i.window === i ? i : (l = i.ownerDocument) ? l.defaultView || l.parentWindow : window, c ? (l = n.relatedTarget || n.toElement, c = r, (l = l ? or(l) : null) !== null && (f = o(l), d = l.tag, l !== f || d !== 5 && d !== 27 && d !== 6) && (l = null)) : (c = null, l = r), c !== l && (d = ya, g = "onMouseLeave", p = "onMouseEnter", m = "mouse", (e === "pointerout" || e === "pointerover") && (d = io, g = "onPointerLeave", p = "onPointerEnter", m = "pointer"), f = c == null ? u : cr(c), h = l == null ? u : cr(l), u = new d(g, m + "leave", c, n, i), u.target = f, u.relatedTarget = h, g = null, or(i) === r && (d = new d(p, m + "enter", l, n, i), d.target = h, d.relatedTarget = f, g = d), f = g, d = c && l ? C(c, l, g6) : null, c !== null && _6(s, u, c, d, !1), l !== null && f !== null && _6(s, f, l, d, !0)));
				}
				e: {
					if (c = r ? cr(r) : window, (l = c.nodeName && c.nodeName.toLowerCase()) === "select" || l === "input" && c.type === "file") var _ = rs;
					else if (wo(c)) {
						if (is) _ = ps;
						else {
							_ = ds;
							var v = us;
						}
					} else !(l = c.nodeName) || l.toLowerCase() !== "input" || c.type !== "checkbox" && c.type !== "radio" ? r && mi(r.elementType) && (_ = rs) : _ = fs;
					if (_ &&= _(e, r)) {
						To(s, _, n, i);
						break e;
					}
					v && v(e, c, r);
				}
				switch (v = r ? cr(r) : window, e) {
					case "focusin":
						(wo(v) || v.contentEditable === "true") && (Cs = v, ws = r, Ts = null);
						break;
					case "focusout":
						Ts = ws = Cs = null;
						break;
					case "mousedown":
						Es = !0;
						break;
					case "contextmenu":
					case "mouseup":
					case "dragend":
						Es = !1, ec(s, n, i);
						break;
					case "selectionchange": if (Ss) break;
					case "keydown":
					case "keyup": ec(s, n, i);
				}
				var y;
				if (fo) e: {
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
				else bo ? vo(e, n) && (b = "onCompositionEnd") : e === "keydown" && n.keyCode === 229 && (b = "onCompositionStart");
				b && (ho && n.locale !== "ko" && (bo || b !== "onCompositionStart" ? b === "onCompositionEnd" && bo && (y = oa()) : (ra = i, ia = "value" in ra ? ra.value : ra.textContent, bo = !0)), v = h6(r, b), 0 < v.length && (b = new wa(b, e, null, n, i), s.push({
					event: b,
					listeners: v
				}), (y || (y = yo(n)) !== null) && (b.data = y))), (y = mo ? xo(e, n) : So(e, n)) && (b = h6(r, "onBeforeInput"), 0 < b.length && (v = new wa("onBeforeInput", "beforeinput", null, n, i), s.push({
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
			if ((i = i.tag) !== 5 && i !== 26 && i !== 27 || a === null || ((i = Ei(e, n)) != null && r.unshift(m6(e, i, a)), (i = Ei(e, t)) != null && r.push(m6(e, i, a))), e.tag === 3) return r;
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
			s !== 5 && s !== 26 && s !== 27 || l === null || (c = l, i ? (l = Ei(n, a)) != null && o.unshift(m6(n, l, c)) : i || (l = Ei(n, a)) != null && o.push(m6(n, l, c))), n = n.return;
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
				if (typeof r == "string") t === "body" || t === "textarea" && r === "" || ui(e, r);
				else if (typeof r == "number" || typeof r == "bigint") t !== "body" && ui(e, "" + r);
				else return;
				break;
			case "className":
				Sr(e, "class", r);
				break;
			case "tabIndex":
				Sr(e, "tabindex", r);
				break;
			case "dir":
			case "role":
			case "viewBox":
			case "width":
			case "height":
				Sr(e, n, r);
				break;
			case "style":
				pi(e, r, o);
				return;
			case "data": if (t !== "object") {
				Sr(e, "data", r);
				break;
			}
			case "src":
			case "href":
				if (r === "" && (t !== "a" || n !== "href") || r == null || typeof r == "function" || typeof r == "symbol" || typeof r == "boolean") {
					e.removeAttribute(n);
					break;
				}
				r = _i(r), e.setAttribute(n, r);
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
				r = _i(r), e.setAttribute(n, r);
				break;
			case "onClick":
				r != null && (e.onclick = vi);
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
				n = _i(r), e.setAttributeNS("http://www.w3.org/1999/xlink", "xlink:href", n);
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
				Q("beforetoggle", e), Q("toggle", e), xr(e, "popover", r);
				break;
			case "xlinkActuate":
				Cr(e, "http://www.w3.org/1999/xlink", "xlink:actuate", r);
				break;
			case "xlinkArcrole":
				Cr(e, "http://www.w3.org/1999/xlink", "xlink:arcrole", r);
				break;
			case "xlinkRole":
				Cr(e, "http://www.w3.org/1999/xlink", "xlink:role", r);
				break;
			case "xlinkShow":
				Cr(e, "http://www.w3.org/1999/xlink", "xlink:show", r);
				break;
			case "xlinkTitle":
				Cr(e, "http://www.w3.org/1999/xlink", "xlink:title", r);
				break;
			case "xlinkType":
				Cr(e, "http://www.w3.org/1999/xlink", "xlink:type", r);
				break;
			case "xmlBase":
				Cr(e, "http://www.w3.org/XML/1998/namespace", "xml:base", r);
				break;
			case "xmlLang":
				Cr(e, "http://www.w3.org/XML/1998/namespace", "xml:lang", r);
				break;
			case "xmlSpace":
				Cr(e, "http://www.w3.org/XML/1998/namespace", "xml:space", r);
				break;
			case "is":
				xr(e, "is", r);
				break;
			case "innerText":
			case "textContent": return;
			default: if (!(2 < n.length) || n[0] !== "o" && n[0] !== "O" || n[1] !== "n" && n[1] !== "N") n = hi.get(n) || n, xr(e, n, r);
			else return;
		}
		L = !0;
	}
	function S6(e, t, n, r, i, o) {
		switch (n) {
			case "style":
				pi(e, r, o);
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
				if (typeof r == "string") ui(e, r);
				else if (typeof r == "number" || typeof r == "bigint") ui(e, "" + r);
				else return;
				break;
			case "onScroll":
				r != null && Q("scroll", e);
				return;
			case "onScrollEnd":
				r != null && Q("scrollend", e);
				return;
			case "onClick":
				r != null && (e.onclick = vi);
				return;
			case "suppressContentEditableWarning":
			case "suppressHydrationWarning":
			case "innerHTML":
			case "ref":
			case "innerText":
			case "textContent": return;
			default:
				if (!pr.hasOwnProperty(n)) e: {
					if (n[0] === "o" && n[1] === "n" && (i = n.endsWith("Capture"), o = n.slice(2, i ? n.length - 7 : void 0), t = e[wn] || null, typeof (t = t == null ? null : t[n]) == "function" && e.removeEventListener(o, t, i), typeof r == "function")) {
						typeof t != "function" && t !== null && (n in e ? e[n] = null : e.hasAttribute(n) && e.removeAttribute(n)), e.addEventListener(o, r, i);
						break e;
					}
					L = !0, n in e ? e[n] = r : !0 === r ? e.setAttribute(n, "") : xr(e, n, r);
				}
				return;
		}
		L = !0;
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
				ai(e, o, c, l, u, s, i, !1);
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
				t = o, n = s, e.multiple = !!r, t == null ? n != null && si(e, !!r, n, !0) : si(e, !!r, t, !1);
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
				li(e, r, i, o);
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
			default: if (mi(t)) {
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
							m !== f && (L = !0), o = m;
							break;
						case "name":
							m !== f && (L = !0), i = m;
							break;
						case "checked":
							m !== f && (L = !0), u = m;
							break;
						case "defaultChecked":
							m !== f && (L = !0), d = m;
							break;
						case "value":
							m !== f && (L = !0), s = m;
							break;
						case "defaultValue":
							m !== f && (L = !0), c = m;
							break;
						case "children":
						case "dangerouslySetInnerHTML":
							if (m != null) throw Error(a(137, t));
							break;
						default: m !== f && $(e, t, p, m, r, f);
					}
				}
				ii(e, s, c, l, u, d, o, i);
				return;
			case "select":
				for (o in m = s = c = p = null, n) if (l = n[o], n.hasOwnProperty(o) && l != null) switch (o) {
					case "value": break;
					case "multiple": m = l;
					default: r.hasOwnProperty(o) || $(e, t, o, null, r, l);
				}
				for (i in r) if (o = r[i], l = n[i], r.hasOwnProperty(i) && (o != null || l != null)) switch (i) {
					case "value":
						o !== l && (L = !0), p = o;
						break;
					case "defaultValue":
						o !== l && (L = !0), c = o;
						break;
					case "multiple": o !== l && (L = !0), s = o;
					default: o !== l && $(e, t, i, o, r, l);
				}
				t = c, n = s, r = m, p == null ? !!r != !!n && (t == null ? si(e, !!n, n ? [] : "", !1) : si(e, !!n, t, !0)) : si(e, !!n, p, !1);
				return;
			case "textarea":
				for (c in m = p = null, n) if (i = n[c], n.hasOwnProperty(c) && i != null && !r.hasOwnProperty(c)) switch (c) {
					case "value":
					case "children": break;
					default: $(e, t, c, null, r, i);
				}
				for (s in r) if (i = r[s], o = n[s], r.hasOwnProperty(s) && (i != null || o != null)) switch (s) {
					case "value":
						i !== o && (L = !0), p = i;
						break;
					case "defaultValue":
						i !== o && (L = !0), m = i;
						break;
					case "children": break;
					case "dangerouslySetInnerHTML":
						if (i != null) throw Error(a(91));
						break;
					default: i !== o && $(e, t, s, i, r, o);
				}
				ci(e, p, m);
				return;
			case "option":
				for (var h in n) p = n[h], n.hasOwnProperty(h) && p != null && !r.hasOwnProperty(h) && (h === "selected" ? e.selected = !1 : $(e, t, h, null, r, p));
				for (l in r) p = r[l], m = n[l], r.hasOwnProperty(l) && p !== m && (p != null || m != null) && (l === "selected" ? (p !== m && (L = !0), e.selected = p && typeof p != "function" && typeof p != "symbol") : $(e, t, l, p, r, m));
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
			default: if (mi(t)) {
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
		return n = rb(n).createElement(e), n[Cn] = r, n[wn] = t, C6(n, e, t), ur(n), n;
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
						a[rr] || s === "SCRIPT" || s === "STYLE" || s === "LINK" && a.rel.toLowerCase() === "stylesheet" || n.removeChild(a), a = o;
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
		var a = or(i);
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
					S8(n), ar(n);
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
			} else if (!e[rr]) switch (t) {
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
		n.dangerouslySetInnerHTML != null && (e.textContent = ""), e.onclick === vi && (e.onclick = null), ar(e);
	}
	function lx(e) {
		for (var t = e.attributes; t.length;) e.removeAttributeNode(t[0]);
		ar(e);
	}
	var ux = /* @__PURE__ */ new Map(), dx = /* @__PURE__ */ new Set();
	function fx(e) {
		if (typeof e.getRootNode == "function") {
			var t = e.getRootNode();
			if (t.nodeType === 9 || t.nodeType === 11) return t;
		}
		return e.nodeType === 9 ? e : e.ownerDocument;
	}
	var px = M.d;
	M.d = {
		f: function() {
			var e = px.f(), t = l4();
			return e || t;
		},
		r: function(e) {
			var t = sr(e);
			t !== null && t.tag === 5 && t.type === "form" ? tg(t) : px.r(e);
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
				var i = "link[rel=\"preload\"][as=\"" + ri(t) + "\"]";
				t === "image" && n && n.imageSrcSet ? (i += "[imagesrcset=\"" + ri(n.imageSrcSet) + "\"]", typeof n.imageSizes == "string" && (i += "[imagesizes=\"" + ri(n.imageSizes) + "\"]")) : i += "[href=\"" + ri(e) + "\"]";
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
					C6(o, "link", e), t === "style" && (o[ir] = !0, o.onload = o.onerror = function() {
						dr(o);
					}), ur(o), r.head.appendChild(o);
				}
			}
		},
		m: function(e, t) {
			px.m(e, t);
			var n = mx;
			if (n && e) {
				var r = t && typeof t.as == "string" ? t.as : "script", i = "link[rel=\"modulepreload\"][as=\"" + ri(r) + "\"][href=\"" + ri(e) + "\"]", a = i;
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
					r = n.createElement("link"), C6(r, "link", e), ur(r), n.head.appendChild(r);
				}
			}
		},
		X: function(e, t) {
			px.X(e, t);
			var n = mx;
			if (n && e) {
				var r = lr(n).hoistableScripts, i = xx(e), a = r.get(i);
				a || ((a = n.querySelector(Sx(i))) || (e = w({
					src: e,
					async: !0
				}, t), (t = ux.get(i)) && Ex(e, t), a = n.createElement("script"), ur(a), C6(a, "link", e), n.head.appendChild(a)), a = {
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
				var i = lr(r).hoistableStyles, a = _x(e);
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
						ur(c), C6(c, "link", e), c._p = new Promise(function(e, t) {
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
				var r = lr(n).hoistableScripts, i = xx(e), a = r.get(i);
				a || ((a = n.querySelector(Sx(i))) || (e = w({
					src: e,
					async: !0,
					type: "module"
				}, t), (t = ux.get(i)) && Ex(e, t), a = n.createElement("script"), ur(a), C6(a, "link", e), n.head.appendChild(a)), a = {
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
			var i = ri(t);
			i = "link[rel=\"" + e + "\"][href=\"" + i + "\"]", typeof n == "string" && (i += "[crossorigin=\"" + n + "\"]"), dx.has(i) || (dx.add(i), e = {
				rel: e,
				crossOrigin: n,
				href: t
			}, r.querySelector(i) === null && (t = r.createElement("link"), C6(t, "link", e), ur(t), r.head.appendChild(t)));
		}
	}
	function gx(e, t, n, r) {
		var i = (i = we.current) ? fx(i) : null;
		if (!i) throw Error(a(446));
		switch (e) {
			case "meta":
			case "title": return null;
			case "style": return typeof n.precedence == "string" && typeof n.href == "string" ? (n = _x(n.href), t = lr(i).hoistableStyles, (r = t.get(n)) || (r = {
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
					var o = lr(i).hoistableStyles, s = o.get(e);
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
			case "script": return t = n.async, typeof (n = n.src) == "string" && t && typeof t != "function" && typeof t != "symbol" ? (n = xx(n), t = lr(i).hoistableScripts, (r = t.get(n)) || (r = {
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
		return "href=\"" + ri(e) + "\"";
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
			if (!0 !== t[ir]) {
				r.loading = 1;
				return;
			}
		} else t = e.createElement("link"), t[ir] = !0, t.onload = t.onerror = dr.bind(null, t), C6(t, "link", n), ur(t), e.head.appendChild(t);
		r.preload = t, t.addEventListener("load", function() {
			return r.loading |= 1;
		}), t.addEventListener("error", function() {
			return r.loading |= 2;
		});
	}
	function xx(e) {
		return "[src=\"" + ri(e) + "\"]";
	}
	function Sx(e) {
		return "script[async]" + e;
	}
	function Cx(e, t, n) {
		if (t.count++, t.instance === null) switch (t.type) {
			case "style":
				var r = e.querySelector("style[data-href~=\"" + ri(n.href) + "\"]");
				if (r) return t.instance = r, ur(r), r;
				var i = w({}, n, {
					"data-href": n.href,
					"data-precedence": n.precedence,
					href: null,
					precedence: null
				});
				return r = (e.ownerDocument || e).createElement("style"), ur(r), C6(r, "style", i), wx(r, n.precedence, e), t.instance = r;
			case "stylesheet":
				i = _x(n.href);
				var o = e.querySelector(vx(i));
				if (o) return t.state.loading |= 4, t.instance = o, ur(o), o;
				r = yx(n), (i = ux.get(i)) && Tx(r, i), o = (e.ownerDocument || e).createElement("link"), ur(o);
				var s = o;
				return s._p = new Promise(function(e, t) {
					s.onload = e, s.onerror = t;
				}), C6(o, "link", r), t.state.loading |= 4, wx(o, n.precedence, e), t.instance = o;
			case "script": return o = xx(n.src), (i = e.querySelector(Sx(o))) ? (t.instance = i, ur(i), i) : (r = n, (i = ux.get(o)) && (r = w({}, n), Ex(r, i)), e = e.ownerDocument || e, i = e.createElement("script"), ur(i), C6(i, "link", r), e.head.appendChild(i), t.instance = i);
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
			if (!(a[rr] || a[Cn] || e === "link" && a.getAttribute("rel") === "stylesheet") && a.namespaceURI !== "http://www.w3.org/2000/svg") {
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
					typeof (t = a._p) == "object" && t && typeof t.then == "function" && (e.count++, e = f5.bind(e), t.then(e, e)), n.state.loading |= 4, n.instance = a, ur(a);
					return;
				}
				a = t.ownerDocument || t, r = yx(r), (i = ux.get(i)) && Tx(r, i), a = a.createElement("link"), ur(a);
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
		_currentValue: _e,
		_currentValue2: _e,
		_threadCount: 0
	};
	function v5(e, t, n, r, i, a, o, s, c) {
		this.tag = 1, this.containerInfo = e, this.pingCache = this.current = this.pendingChildren = null, this.timeoutHandle = -1, this.callbackNode = this.next = this.pendingContext = this.context = this.cancelPendingCommit = null, this.callbackPriority = 0, this.expirationTimes = un(-1), this.entangledLanes = this.shellSuspendCounter = this.errorRecoveryDisabledLanes = this.expiredLanes = this.warmLanes = this.pingedLanes = this.suspendedLanes = this.pendingLanes = 0, this.entanglements = un(0), this.hiddenUpdates = un(null), this.identifierPrefix = r, this.onUncaughtError = i, this.onCaughtError = a, this.onRecoverableError = o, this.pooledCache = null, this.pooledCacheLanes = 0, this.formState = c, this.transitionTypes = null, this.incompleteTransitions = /* @__PURE__ */ new Map();
	}
	function y5(e, t, n, r, i, a, o, s, c, l, u, d) {
		return e = new v5(e, t, n, o, c, l, u, d, s), t = 1, !0 === a && (t |= 24), a = al(3, null, null, t), e.current = a, a.stateNode = e, t = id(), t.refCount++, e.pooledCache = t, t.refCount++, a.memoizedState = {
			element: r,
			isDehydrated: n,
			cache: t
		}, pf(a), e;
	}
	function b5(e, t, n, r, i, a) {
		i = function(e) {
			return e ? e = rl : rl;
		}(i), r.context === null ? r.context = i : r.pendingContext = i, r = hf(t), r.payload = { element: n }, (a = a === void 0 ? null : a) !== null && (r.callback = a), (n = gf(e, r, t)) !== null && (i4(n, e, t), _f(n, e, t));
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
			var t = el(e, 67108864);
			t !== null && i4(t, e, 67108864), S5(e, 67108864);
		}
	}
	function w5(e) {
		if (e.tag === 13 || e.tag === 31) {
			var t = t4();
			t = vn(t);
			var n = el(e, t);
			n !== null && i4(n, e, t), S5(e, t);
		}
	}
	var T5 = !0;
	function E5(e, t, n, r) {
		var i = j.T;
		j.T = null;
		var a = M.p;
		try {
			M.p = 2, t7(e, t, n, r);
		} finally {
			M.p = a, j.T = i;
		}
	}
	function e7(e, t, n, r) {
		var i = j.T;
		j.T = null;
		var a = M.p;
		try {
			M.p = 8, t7(e, t, n, r);
		} finally {
			M.p = a, j.T = i;
		}
	}
	function t7(e, t, n, r) {
		if (T5) {
			var i = n7(r);
			if (i === null) p6(e, t, r, r7, n), m7(e, r);
			else if (g7(i, e, t, n, r)) r.stopPropagation();
			else if (m7(e, r), t & 4 && -1 < p7.indexOf(e)) {
				for (; i !== null;) {
					var a = sr(i);
					if (a !== null) switch (a.tag) {
						case 3:
							if ((a = a.stateNode).current.memoizedState.isDehydrated) {
								var o = rn(a.pendingLanes);
								if (o !== 0) {
									var s = a;
									for (s.pendingLanes |= 2, s.entangledLanes |= 2; o;) {
										var c = 1 << 31 - Tt(o);
										s.entanglements[1] |= c, o &= ~c;
									}
									x3(a), !(G & 6) && (m2 = pt() + 500, S3(0, !1));
								}
							}
							break;
						case 31:
						case 13: (s = el(a, 2)) !== null && i4(s, a, 2), l4(), S5(a, 2);
					}
					if ((a = n7(r)) === null && p6(e, t, r, r7, n), a === i) break;
					i = a;
				}
				i !== null && r.stopPropagation();
			} else p6(e, t, r, null, n);
		}
	}
	function n7(e) {
		return e = bi(e), i7(e);
	}
	var r7 = null;
	function i7(e) {
		if (r7 = null, (e = or(e)) !== null) {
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
			case "message": switch (mt()) {
				case ht: return 2;
				case gt: return 8;
				case _t:
				case vt: return 32;
				case yt: return 268435456;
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
		}, t !== null && (t = sr(t)) !== null && C5(t), e) : (e.eventSystemFlags |= r, t = e.targetContainers, i !== null && t.indexOf(i) === -1 && t.push(i), e);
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
		var t = or(e.target);
		if (t !== null) {
			var n = o(t);
			if (n !== null) {
				if ((t = n.tag) === 13) {
					if ((t = s(n)) !== null) {
						e.blockedOn = t, xn(e.priority, function() {
							w5(n);
						});
						return;
					}
				} else if (t === 31) {
					if ((t = c(n)) !== null) {
						e.blockedOn = t, xn(e.priority, function() {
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
				yi = r, n.target.dispatchEvent(r), yi = null;
			} else return (t = sr(n)) !== null && C5(t), e.blockedOn = n, !1;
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
				var a = sr(n);
				a !== null && (e.splice(t, 3), t -= 3, Eh(a, {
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
			var i = n[r], a = n[r + 1], o = i[wn] || null;
			if (typeof a == "function") o || C7(n);
			else if (o) {
				var s = null;
				if (a && a.hasAttribute("formAction")) {
					if (i = a, o = a[wn] || null) s = o.formAction;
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
			b5(e.current, 2, null, e, null, null), l4(), t[Tn] = null;
		}
	};
	function e9(e) {
		this._internalRoot = e;
	}
	e9.prototype.unstable_scheduleHydration = function(e) {
		if (e) {
			var t = bn();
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
	M.findDOMNode = function(e) {
		var t = e._reactInternals;
		if (t === void 0) throw typeof e.render == "function" ? Error(a(188)) : (e = Object.keys(e).join(","), Error(a(268, e)));
		return e = u(t), e = e === null ? null : d(e), e = e === null ? null : e.stateNode;
	};
	var n9 = {
		bundleType: 0,
		version: "19.3.1",
		rendererPackageName: "react-dom",
		currentDispatcherRef: j,
		reconcilerVersion: "19.3.1"
	};
	if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ < "u") {
		var r9 = __REACT_DEVTOOLS_GLOBAL_HOOK__;
		if (!r9.isDisabled && r9.supportsFiber) try {
			St = r9.inject(n9), Ct = r9;
		} catch {}
	}
	e.createRoot = function(e, t) {
		if (!e || e.nodeType !== 1 && e.nodeType !== 9 && e.nodeType !== 11) throw Error(a(299));
		var n = !1, r = "", i = Sg, o = Cg, s = wg;
		return t != null && (!0 === t.unstable_strictMode && (n = !0), t.identifierPrefix !== void 0 && (r = t.identifierPrefix), t.onUncaughtError !== void 0 && (i = t.onUncaughtError), t.onCaughtError !== void 0 && (o = t.onCaughtError), t.onRecoverableError !== void 0 && (s = t.onRecoverableError)), t = y5(e, 1, !1, null, null, n, r, null, i, o, s, T7), e[Tn] = t.current, d6(e), new E7(t);
	};
})), vn = (/* @__PURE__ */ e(((e, t) => {
	function n() {
		if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ < "u" && typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE == "function") try {
			__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(n);
		} catch (e) {
			console.error(e);
		}
	}
	n(), t.exports = _n();
})))(), yn = 1e4, bn = 128;
function xn(e) {
	let t = [];
	for (let n of e) {
		let e = Math.floor((n.number - 1) / bn), r = t.at(-1);
		r?.id === e ? r.lines.push(n) : t.push({
			id: e,
			lines: [n]
		});
	}
	let n = (e) => t.map((n, r) => /* @__PURE__ */ v.jsx(Cn, {
		lines: n.lines,
		last: r === t.length - 1,
		numbers: e
	}, n.id));
	return {
		numbers: n(!0),
		text: n(!1)
	};
}
function Sn(e) {
	return e.map((e) => e.text).join("\n");
}
var Cn = r.memo(function({ lines: e, numbers: t, last: n }) {
	let r = t ? e.map((e) => e.number).join("\n") : Sn(e);
	return /* @__PURE__ */ v.jsx("span", { children: n ? r : r + "\n" });
}, (e, t) => e.numbers === t.numbers && e.last === t.last && e.lines.length === t.lines.length && e.lines.every((e, n) => e === t.lines[n]));
function wn({ config: e, transport: t, onBack: n }) {
	let [i, o] = r.useState([]), [s, l] = r.useState(e.tail ?? 1e3), [u, d] = r.useState(""), [f, p] = r.useState(!0), [m, h] = r.useState(null), [g, _] = r.useState(null), [y, b] = r.useState(!1), [x, S] = r.useState("connecting"), [C, w] = r.useState(""), [T, E] = r.useState(0), [ee, D] = r.useState(null), te = r.useRef([]), O = r.useRef(0), A = r.useRef(null), ne = r.useRef(null), re = e.appId || "";
	function ie() {
		A.current !== null && cancelAnimationFrame(A.current), A.current = null, te.current = [], O.current = 0, o([]), h(null), _(null);
	}
	r.useEffect(() => {
		if (ie(), S("connecting"), w(""), D(null), !re || !e.namespace) {
			S("error"), w("An application and namespace are required to view driver logs.");
			return;
		}
		let n = !0, r = !1, i = !1, a;
		function l() {
			if (A.current = null, !n) return;
			let e = te.current, t = e.length === 1e4 ? O.current % yn : 0;
			o(t ? e.slice(t).concat(e.slice(0, t)) : e.slice());
		}
		function u() {
			n && (i = !0, S("live"), w(""));
		}
		function d(e) {
			if (!n) return;
			let t = typeof e.data == "string" ? e.data : String(e.data), r = t.split(/\r?\n/);
			t.endsWith("\n") && r.pop();
			for (let e of r) {
				let t = O.current % yn;
				te.current[t] = {
					number: ++O.current,
					text: e
				};
			}
			A.current === null && (A.current = requestAnimationFrame(l));
		}
		function f() {
			n && (r = !0, S("error"), w("The log connection failed. Check your connection and try reconnecting."));
		}
		function p(e) {
			n && (e.code === 1008 ? (S("error"), w("Logs are unavailable for this application, or you do not have access.")) : e.code === 1011 || e.code !== 1e3 && e.code !== 1005 ? (S("error"), w(i ? "The log stream was interrupted. Reconnect to try again." : "The log stream could not be opened. The logs may be unavailable, you may not have access, or the service may be unreachable.")) : r || (S("closed"), w("The log stream has ended. Reconnect to load the latest available logs.")), A.current !== null && (cancelAnimationFrame(A.current), l()));
		}
		try {
			a = t.openLogs(e.namespace, re, s);
		} catch (e) {
			S("error"), w(c(e));
			return;
		}
		return a.addEventListener("open", u), a.addEventListener("message", d), a.addEventListener("error", f), a.addEventListener("close", p), () => {
			n = !1, a.removeEventListener("open", u), a.removeEventListener("message", d), a.removeEventListener("error", f), a.removeEventListener("close", p), A.current !== null && cancelAnimationFrame(A.current), A.current = null, a.close();
		};
	}, [
		re,
		e.namespace,
		s,
		T,
		t
	]);
	let se = i.at(-1)?.number ?? 0, ce = se - i.length, le = m?.lines ?? i, { visible: ue, text: de, numbers: fe } = r.useMemo(() => {
		let e = u.toLowerCase(), t = e ? le.filter((t) => t.text.toLowerCase().includes(e)) : le;
		return {
			visible: t,
			...xn(t)
		};
	}, [le, u]);
	r.useLayoutEffect(() => {
		f && !m && ne.current && (ne.current.scrollTop = ne.current.scrollHeight);
	}, [
		ue,
		f,
		m,
		y
	]);
	async function pe() {
		try {
			await navigator.clipboard.writeText(Sn(ue)), D(`${ue.length.toLocaleString()} visible log lines copied.`);
		} catch {
			D("Copy is unavailable in this browser. You can download the logs instead.");
		}
	}
	let me = [.../* @__PURE__ */ new Set([
		100,
		1e3,
		5e3,
		yn,
		-1,
		s
	])], he = a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(e.namespace)}`);
	return /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
		e.embedded ? /* @__PURE__ */ v.jsxs("button", {
			className: "back-link",
			onClick: n,
			children: [/* @__PURE__ */ v.jsx(k, { name: "back" }), "Applications"]
		}) : /* @__PURE__ */ v.jsxs("a", {
			className: "back-link",
			href: he,
			children: [/* @__PURE__ */ v.jsx(k, { name: "back" }), "Applications"]
		}),
		/* @__PURE__ */ v.jsxs("header", {
			className: "page-heading logs-heading",
			children: [/* @__PURE__ */ v.jsxs("div", { children: [
				/* @__PURE__ */ v.jsx("div", {
					className: "eyebrow",
					children: "DRIVER OUTPUT"
				}),
				/* @__PURE__ */ v.jsxs("h1", {
					tabIndex: -1,
					children: ["Application logs", /* @__PURE__ */ v.jsx("span", {
						className: "heading-dot",
						children: "."
					})]
				}),
				/* @__PURE__ */ v.jsxs("p", {
					className: "log-identity",
					children: [
						/* @__PURE__ */ v.jsx("span", { children: re || "No application selected" }),
						/* @__PURE__ */ v.jsx("span", {
							className: "identity-divider",
							children: "/"
						}),
						/* @__PURE__ */ v.jsx("span", { children: e.namespace })
					]
				})
			] }), /* @__PURE__ */ v.jsxs("span", {
				className: `connection-badge connection-${x}`,
				role: "status",
				children: [/* @__PURE__ */ v.jsx("span", { className: "status-dot" }), x === "live" ? "Live stream" : x === "connecting" ? "Connecting" : x === "closed" ? "Stream ended" : "Disconnected"]
			})]
		}),
		/* @__PURE__ */ v.jsxs("div", {
			className: "log-controls",
			children: [/* @__PURE__ */ v.jsxs("div", {
				className: "log-controls-group",
				children: [/* @__PURE__ */ v.jsxs("label", {
					className: "tail-control",
					htmlFor: "console-tail",
					children: ["Initial lines", /* @__PURE__ */ v.jsx("select", {
						id: "console-tail",
						value: s,
						onChange: (e) => l(Number(e.target.value)),
						children: me.map((e) => /* @__PURE__ */ v.jsx("option", {
							value: e,
							children: e <= 0 ? "All available" : e.toLocaleString()
						}, e))
					})]
				}), /* @__PURE__ */ v.jsxs("button", {
					className: `button button-secondary ${f ? "" : "button-active"}`,
					onClick: () => p((e) => !e),
					"aria-pressed": !f,
					children: [/* @__PURE__ */ v.jsx(k, { name: f ? "pause" : "play" }), f ? "Pause auto-scroll" : "Resume auto-scroll"]
				})]
			}), /* @__PURE__ */ v.jsxs("div", {
				className: "log-controls-group",
				children: [
					/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						"aria-pressed": !!m,
						onClick: () => h(m ? null : {
							lines: i,
							lastNumber: se,
							dropped: ce
						}),
						children: m ? "Return to live output" : "Freeze reading view"
					}),
					/* @__PURE__ */ v.jsxs("button", {
						className: "button button-secondary",
						onClick: () => E((e) => e + 1),
						disabled: x === "connecting",
						children: [/* @__PURE__ */ v.jsx(k, { name: "refresh" }), "Reconnect"]
					}),
					/* @__PURE__ */ v.jsxs("button", {
						className: "button button-secondary",
						onClick: () => void pe(),
						disabled: !ue.length,
						children: [/* @__PURE__ */ v.jsx(k, { name: "copy" }), "Copy visible"]
					}),
					/* @__PURE__ */ v.jsxs("button", {
						className: "button button-secondary",
						onClick: function() {
							ae(Sn(i), `${re.replace(/[^a-zA-Z0-9_.-]/g, "_") || "application"}.log`);
						},
						disabled: !i.length,
						children: [/* @__PURE__ */ v.jsx(k, { name: "download" }), "Download live buffer"]
					}),
					/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						disabled: !ue.length,
						onClick: () => _(Sn(ue)),
						children: "Prepare excerpt"
					})
				]
			})]
		}),
		m && /* @__PURE__ */ v.jsxs("p", {
			className: "notice notice-info",
			children: [
				"Reading view frozen.",
				" ",
				(se - m.lastNumber).toLocaleString(),
				" new lines received · ",
				(ce - m.dropped).toLocaleString(),
				" live-buffer lines discarded since freezing. Search and Copy visible use this snapshot."
			]
		}),
		C && /* @__PURE__ */ v.jsxs("div", {
			className: `notice ${x === "error" ? "notice-warning" : "notice-info"}`,
			role: x === "error" ? "alert" : "status",
			children: [/* @__PURE__ */ v.jsx(k, { name: x === "error" ? "alert" : "check" }), /* @__PURE__ */ v.jsx("span", { children: C })]
		}),
		ee && /* @__PURE__ */ v.jsxs("div", {
			className: "notice notice-info",
			role: "status",
			children: [/* @__PURE__ */ v.jsx("span", { children: ee }), /* @__PURE__ */ v.jsx("button", {
				className: "icon-button",
				"aria-label": "Dismiss notification",
				onClick: () => D(null),
				children: /* @__PURE__ */ v.jsx(k, { name: "close" })
			})]
		}),
		/* @__PURE__ */ v.jsxs("section", {
			className: "log-card",
			"aria-label": "Driver logs",
			children: [
				/* @__PURE__ */ v.jsxs("div", {
					className: "log-toolbar",
					children: [/* @__PURE__ */ v.jsxs("div", {
						className: "terminal-label",
						children: [
							/* @__PURE__ */ v.jsx(k, { name: "terminal" }),
							/* @__PURE__ */ v.jsx("span", { children: "Driver logs" }),
							/* @__PURE__ */ v.jsx("span", { className: "terminal-dot" })
						]
					}), /* @__PURE__ */ v.jsxs("div", {
						className: "log-search-controls",
						children: [
							/* @__PURE__ */ v.jsxs("label", {
								className: "search-field log-search",
								children: [
									/* @__PURE__ */ v.jsx(k, { name: "search" }),
									/* @__PURE__ */ v.jsx("span", {
										className: "sr-only",
										children: "Search logs"
									}),
									/* @__PURE__ */ v.jsx("input", {
										type: "search",
										placeholder: "Find in logs…",
										value: u,
										onChange: (e) => d(e.target.value)
									})
								]
							}),
							/* @__PURE__ */ v.jsxs("label", {
								className: "wrap-control",
								children: [/* @__PURE__ */ v.jsx("input", {
									type: "checkbox",
									checked: y,
									onChange: (e) => b(e.target.checked)
								}), "Wrap lines"]
							}),
							/* @__PURE__ */ v.jsx("button", {
								className: "log-clear",
								onClick: ie,
								disabled: !i.length,
								children: "Clear"
							})
						]
					})]
				}),
				/* @__PURE__ */ v.jsx("div", {
					ref: ne,
					className: `log-viewport ${y ? "log-wrap" : ""}`,
					tabIndex: 0,
					"aria-label": "Log output",
					onScroll: () => {
						let e = ne.current;
						e && f && e.scrollHeight - e.scrollTop - e.clientHeight > 40 && p(!1);
					},
					children: ue.length ? /* @__PURE__ */ v.jsxs("div", {
						className: "log-content",
						children: [/* @__PURE__ */ v.jsx("pre", {
							className: "log-numbers",
							"aria-hidden": "true",
							children: fe
						}), /* @__PURE__ */ v.jsx("pre", {
							className: "log-text",
							"data-testid": "log-text",
							children: de
						})]
					}) : /* @__PURE__ */ v.jsx("div", {
						className: "log-empty",
						children: u ? /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
							/* @__PURE__ */ v.jsx(k, { name: "search" }),
							/* @__PURE__ */ v.jsx("strong", { children: "No matching log lines" }),
							/* @__PURE__ */ v.jsx("span", { children: m ? "Try another search in this frozen snapshot." : "Try another search. New lines continue to arrive." })
						] }) : /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
							/* @__PURE__ */ v.jsx(k, { name: "terminal" }),
							/* @__PURE__ */ v.jsx("strong", { children: x === "connecting" ? "Opening the log stream…" : x === "live" ? "Waiting for log output" : "No log lines to display" }),
							/* @__PURE__ */ v.jsx("span", { children: x === "live" ? "New lines will appear here as the driver writes them." : "Use Reconnect to request available driver logs." })
						] })
					})
				}),
				/* @__PURE__ */ v.jsxs("div", {
					className: "log-footer",
					children: [/* @__PURE__ */ v.jsxs("span", { children: [
						ue.length.toLocaleString(),
						" ",
						u ? "matching" : "visible",
						" /",
						" ",
						le.length.toLocaleString(),
						" ",
						m ? "snapshot" : "buffered",
						" lines",
						ce > 0 ? ` · ${ce.toLocaleString()} older lines discarded` : ""
					] }), /* @__PURE__ */ v.jsxs("span", { children: [
						m ? "Reading view frozen" : f ? "Following output" : "Auto-scroll paused",
						" ",
						"· Buffer limit ",
						yn.toLocaleString()
					] })]
				})
			]
		}),
		/* @__PURE__ */ v.jsx("p", {
			className: "log-help",
			children: "Copy visible uses the current search and reading snapshot. Download live buffer includes all currently buffered lines, including lines hidden by search, and uses the application ID in its filename. Prepare excerpt lets you review and mask a bounded selection locally. Changing the tail limit, reconnecting or clearing starts a fresh buffer and ends a frozen reading view."
		}),
		g !== null && /* @__PURE__ */ v.jsx(oe, {
			text: g,
			onClose: () => _(null)
		})
	] });
}
// src/Runs.tsx
var Tn = {
	q: "",
	from: "",
	to: ""
};
function En(e) {
	if (!e) return "—";
	let t = new Date(e);
	return Number.isNaN(t.getTime()) ? "—" : t.toISOString().slice(0, 19).replace("T", " ") + " UTC";
}
function er({ config: e, transport: t, namespaceEditable: n, onNamespaceChange: i }) {
	let [a, s] = r.useState(e.namespace), [l, u] = r.useState(""), [d, f] = r.useState("all"), [p, m] = r.useState(Tn), [h, g] = r.useState(Tn), _ = p.from && p.to && p.from > p.to, y = p.q.trim() !== h.q || p.from !== h.from || p.to !== h.to, [b, x] = r.useState([]), [S, C] = r.useState(null), [w, T] = r.useState(!1), [E, ee] = r.useState(null), [D, te] = r.useState(), [O, A] = r.useState(null), [re, ie] = r.useState(null), ae = r.useRef(null), oe = !!(e.runsEnabled && t.listRuns), se = r.useCallback(async (n) => {
		n && ae.current || (ae.current?.abort(), ae.current = new AbortController());
		let r = ae.current;
		if (oe && t.listRuns) {
			T(!0), ee(null), !n && t.runsConfig && t.runsConfig(r.signal).then((t) => {
				r.signal.aborted || ie(t.collection?.find((t) => t.namespace === e.namespace) ?? null);
			}).catch(() => {
				r.signal.aborted || ie(null);
			});
			try {
				let i = await t.listRuns({
					namespace: e.namespace,
					status: l,
					presence: d,
					...h,
					limit: 50,
					cursor: n,
					signal: r.signal
				});
				if (r.signal.aborted) return;
				x((e) => {
					let t = new Map((n ? e : []).map((e) => [`${e.namespace}/${e.uid}`, e]));
					for (let e of i.items) t.set(`${e.namespace}/${e.uid}`, e);
					return [...t.values()];
				}), C(i.next_cursor);
			} catch (e) {
				r.signal.aborted || (ee(c(e)), te(n));
			} finally {
				r.signal.aborted || T(!1);
			}
		}
	}, [
		e.namespace,
		l,
		d,
		h,
		t,
		oe
	]);
	return r.useEffect(() => (x([]), C(null), A(null), s(e.namespace), se(), () => ae.current?.abort()), [se, e.namespace]), oe ? /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
		/* @__PURE__ */ v.jsxs("header", {
			className: "page-heading",
			children: [/* @__PURE__ */ v.jsxs("div", { children: [
				/* @__PURE__ */ v.jsx("div", {
					className: "eyebrow",
					children: "SPARK ON KUBERNETES"
				}),
				/* @__PURE__ */ v.jsxs("h1", { children: ["Recorded runs", /* @__PURE__ */ v.jsx("span", {
					className: "heading-dot",
					children: "."
				})] }),
				/* @__PURE__ */ v.jsx("p", {
					className: "page-description",
					children: "Keep a record after pods are removed. Status is the last observed phase."
				})
			] }), /* @__PURE__ */ v.jsxs("button", {
				className: "button button-secondary refresh-button",
				disabled: w,
				onClick: () => void se(),
				children: [/* @__PURE__ */ v.jsx(k, {
					name: "refresh",
					className: w ? "spinning" : ""
				}), "Refresh"]
			})]
		}),
		/* @__PURE__ */ v.jsxs("div", {
			className: "scope-bar",
			children: [n ? /* @__PURE__ */ v.jsxs("form", {
				className: "namespace-form",
				onSubmit: (e) => {
					e.preventDefault(), a.trim() && i(a.trim());
				},
				children: [
					/* @__PURE__ */ v.jsxs("label", {
						htmlFor: "runs-namespace",
						children: [/* @__PURE__ */ v.jsx(k, { name: "layers" }), "Namespace"]
					}),
					/* @__PURE__ */ v.jsx("input", {
						id: "runs-namespace",
						value: a,
						onChange: (e) => s(e.target.value),
						required: !0,
						maxLength: 63,
						pattern: "[a-z0-9](([a-z0-9]|-)*[a-z0-9])?",
						autoComplete: "off",
						spellCheck: !1
					}),
					/* @__PURE__ */ v.jsx("button", {
						className: "button button-small button-secondary",
						type: "submit",
						disabled: !a.trim() || a.trim() === e.namespace,
						children: "Apply"
					})
				]
			}) : /* @__PURE__ */ v.jsxs("span", {
				className: "namespace-label",
				children: ["Namespace ", /* @__PURE__ */ v.jsx("strong", { children: e.namespace })]
			}), /* @__PURE__ */ v.jsx("span", {
				className: "muted",
				children: "Read-only metadata · refreshed on request"
			})]
		}),
		re?.namespace === e.namespace && !re.fresh && /* @__PURE__ */ v.jsxs("div", {
			className: "notice notice-warning",
			role: "status",
			children: [/* @__PURE__ */ v.jsx(k, { name: "alert" }), /* @__PURE__ */ v.jsxs("span", { children: [
				/* @__PURE__ */ v.jsxs("strong", { children: [
					"Collection for ",
					re.namespace,
					" is stale."
				] }),
				" ",
				"Records may not reflect current pods. Last successful collection:",
				" ",
				re.last_success ? En(re.last_success) : "never",
				re.last_error && ` · last error: ${re.last_error.replace(/_/g, " ")}`,
				"."
			] })]
		}),
		/* @__PURE__ */ v.jsxs("section", {
			className: "applications-card",
			"aria-label": "Recorded runs",
			children: [
				/* @__PURE__ */ v.jsxs("div", {
					className: "table-toolbar runs-toolbar",
					children: [/* @__PURE__ */ v.jsx("h2", { children: "Run history" }), /* @__PURE__ */ v.jsxs("div", {
						className: "table-filters runs-filters",
						children: [
							/* @__PURE__ */ v.jsx("label", {
								htmlFor: "runs-status",
								children: "Last status"
							}),
							/* @__PURE__ */ v.jsxs("select", {
								id: "runs-status",
								value: l,
								onChange: (e) => u(e.target.value),
								children: [/* @__PURE__ */ v.jsx("option", {
									value: "",
									children: "All statuses"
								}), [
									"Pending",
									"Running",
									"Succeeded",
									"Failed",
									"Unknown"
								].map((e) => /* @__PURE__ */ v.jsx("option", { children: e }, e))]
							}),
							/* @__PURE__ */ v.jsx("label", {
								htmlFor: "runs-presence",
								children: "Pod observation"
							}),
							/* @__PURE__ */ v.jsxs("select", {
								id: "runs-presence",
								value: d,
								onChange: (e) => f(e.target.value),
								children: [
									/* @__PURE__ */ v.jsx("option", {
										value: "all",
										children: "All records"
									}),
									/* @__PURE__ */ v.jsx("option", {
										value: "present",
										children: "Seen in latest collection"
									}),
									/* @__PURE__ */ v.jsx("option", {
										value: "missing",
										children: "No longer observed"
									})
								]
							})
						]
					})]
				}),
				/* @__PURE__ */ v.jsxs("form", {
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
						/* @__PURE__ */ v.jsxs("label", {
							className: "runs-query",
							children: ["Application ID or name", /* @__PURE__ */ v.jsx("input", {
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
						/* @__PURE__ */ v.jsxs("label", { children: ["First seen from (UTC)", /* @__PURE__ */ v.jsx("input", {
							type: "date",
							max: "9999-12-31",
							value: p.from,
							onChange: (e) => m({
								...p,
								from: e.target.value
							})
						})] }),
						/* @__PURE__ */ v.jsxs("label", { children: ["First seen through (UTC)", /* @__PURE__ */ v.jsx("input", {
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
						/* @__PURE__ */ v.jsxs("div", {
							className: "runs-actions",
							children: [/* @__PURE__ */ v.jsxs("button", {
								type: "submit",
								className: "button button-secondary",
								disabled: !!_,
								children: [/* @__PURE__ */ v.jsx(k, { name: "search" }), "Search"]
							}), /* @__PURE__ */ v.jsx("button", {
								type: "button",
								className: "button button-secondary",
								onClick: () => {
									m(Tn), g(Tn), u(""), f("all");
								},
								children: "Reset filters"
							})]
						}),
						_ ? /* @__PURE__ */ v.jsx("p", {
							id: "runs-date-error",
							role: "alert",
							children: "The end date must be on or after the start date."
						}) : y ? /* @__PURE__ */ v.jsx("p", {
							className: "muted",
							role: "status",
							children: "Select Search to apply changes."
						}) : null
					]
				}),
				E && /* @__PURE__ */ v.jsxs("div", {
					className: "notice notice-error",
					role: "alert",
					children: [/* @__PURE__ */ v.jsx("p", { children: E }), /* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						disabled: w,
						onClick: () => void se(D),
						children: "Retry"
					})]
				}),
				w && !b.length && /* @__PURE__ */ v.jsxs("div", {
					className: "empty-state",
					role: "status",
					children: [/* @__PURE__ */ v.jsx("span", { className: "loading-ring" }), "Loading recorded runs…"]
				}),
				!w && !E && !b.length && /* @__PURE__ */ v.jsxs("div", {
					className: "empty-state",
					role: "status",
					children: [/* @__PURE__ */ v.jsx("h3", { children: "No recorded runs" }), /* @__PURE__ */ v.jsx("p", { children: "Try another filter or refresh after the recorder observes a driver pod." })]
				}),
				b.length > 0 && /* @__PURE__ */ v.jsx("div", {
					className: "table-scroll",
					children: /* @__PURE__ */ v.jsxs("table", {
						className: "application-table",
						children: [
							/* @__PURE__ */ v.jsxs("caption", {
								className: "sr-only",
								children: [
									"Recorded runs in ",
									e.namespace,
									"; status is the last observed phase."
								]
							}),
							/* @__PURE__ */ v.jsx("thead", { children: /* @__PURE__ */ v.jsxs("tr", { children: [
								/* @__PURE__ */ v.jsx("th", { children: "Application" }),
								/* @__PURE__ */ v.jsx("th", { children: "Last status" }),
								/* @__PURE__ */ v.jsx("th", { children: "Pod observation" }),
								/* @__PURE__ */ v.jsx("th", { children: "First seen" }),
								/* @__PURE__ */ v.jsx("th", { children: "Last seen" })
							] }) }),
							/* @__PURE__ */ v.jsx("tbody", { children: b.map((e) => /* @__PURE__ */ v.jsxs("tr", { children: [
								/* @__PURE__ */ v.jsxs("td", { children: [/* @__PURE__ */ v.jsx("button", {
									className: "application-name",
									onClick: () => A(e),
									children: e.name
								}), /* @__PURE__ */ v.jsx("div", {
									className: "application-meta mono",
									children: e.app_id || e.driver_pod
								})] }),
								/* @__PURE__ */ v.jsx("td", { children: /* @__PURE__ */ v.jsx(j, { status: e.status }) }),
								/* @__PURE__ */ v.jsx("td", { children: e.disappeared_at ? "No longer observed" : "Seen in latest collection" }),
								/* @__PURE__ */ v.jsx("td", { children: En(e.first_seen) }),
								/* @__PURE__ */ v.jsx("td", { children: En(e.last_seen) })
							] }, `${e.namespace}/${e.uid}`)) })
						]
					})
				}),
				/* @__PURE__ */ v.jsxs("div", {
					className: "table-footer",
					children: [/* @__PURE__ */ v.jsxs("span", { children: [
						b.length,
						" recorded ",
						b.length === 1 ? "run" : "runs",
						" loaded"
					] }), S && /* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						disabled: w,
						onClick: () => void se(S),
						children: w ? "Loading…" : "Load more"
					})]
				})
			]
		}),
		O && /* @__PURE__ */ v.jsxs(ne, {
			title: O.name,
			onClose: () => A(null),
			children: [
				/* @__PURE__ */ v.jsx("p", {
					className: "notice",
					children: "This is a recorded snapshot. A missing pod does not establish that its application failed."
				}),
				/* @__PURE__ */ v.jsx("dl", {
					className: "run-details",
					children: [
						["Run identity", O.uid],
						["Namespace", O.namespace],
						["Application ID", O.app_id],
						["Driver pod", O.driver_pod],
						["Last status", O.status],
						["Image", O.image],
						["Spark version", O.spark_version],
						["Created", En(O.created_at)],
						["First seen", En(O.first_seen)],
						["Last seen", En(O.last_seen)],
						["No longer observed since", En(O.disappeared_at)]
					].map(([e, t]) => /* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: e }), /* @__PURE__ */ v.jsx("dd", { children: t || "—" })] }, e))
				}),
				!e.embedded && !O.disappeared_at && O.app_id && O.driver_pod && O.uid && /* @__PURE__ */ v.jsx("div", {
					className: "dialog-actions",
					children: /* @__PURE__ */ v.jsxs("a", {
						className: "button button-secondary",
						href: o(e, {
							namespace: O.namespace,
							app_id: O.app_id,
							driver_pod: O.driver_pod,
							driver_uid: O.uid
						}),
						children: ["Check live driver ", /* @__PURE__ */ v.jsx(k, { name: "arrow" })]
					})
				})
			]
		})
	] }) : /* @__PURE__ */ v.jsxs("div", {
		className: "empty-state",
		role: "status",
		children: [/* @__PURE__ */ v.jsx("h1", { children: "Run history is not available" }), /* @__PURE__ */ v.jsx("p", { children: "Ask the service administrator to enable the metadata recorder." })]
	});
}
function tr({ config: e, transport: t, Submit: n, RunView: i, ConnectServers: o, Resources: s, namespaceEditable: c = e.namespaceEditable ?? !0 }) {
	let l = r.useMemo(() => t ?? d({ basePath: e.basePath }), [t, e.basePath]), [u, f] = r.useState({
		view: e.view,
		namespace: e.namespace,
		appId: e.appId
	});
	r.useEffect(() => {
		f({
			view: e.view,
			namespace: e.namespace,
			appId: e.appId
		});
	}, [
		e.view,
		e.namespace,
		e.appId
	]);
	let p = r.useRef(null), m = r.useRef(!1), h = r.useRef(void 0), [g, _] = r.useState();
	r.useEffect(() => {
		m.current && (m.current = !1, p.current?.querySelector("h1")?.focus());
	}, [u.view]);
	let y = {
		...e,
		...u
	};
	function b(t) {
		if (f((e) => ({
			...e,
			namespace: t
		})), !e.embedded) {
			let e = new URL(window.location.href);
			e.searchParams.set("namespace", t), window.history.replaceState(window.history.state, "", e);
		}
	}
	return /* @__PURE__ */ v.jsxs("div", {
		className: `spark-console ${e.embedded ? "console-embedded" : "console-standalone"}`,
		children: [!e.embedded && /* @__PURE__ */ v.jsxs("aside", {
			className: "console-sidebar",
			"aria-label": "Console navigation",
			children: [
				/* @__PURE__ */ v.jsxs("a", {
					className: "brand",
					href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(u.namespace)}`),
					children: [/* @__PURE__ */ v.jsx(A, {}), /* @__PURE__ */ v.jsxs("span", { children: ["spark", /* @__PURE__ */ v.jsx("span", {
						className: "brand-subtitle",
						children: "ON KUBERNETES"
					})] })]
				}),
				/* @__PURE__ */ v.jsx("div", {
					className: "sidebar-section-label",
					children: "WORKSPACE"
				}),
				/* @__PURE__ */ v.jsxs("nav", { children: [
					/* @__PURE__ */ v.jsxs("a", {
						className: `sidebar-link ${["apps", "run"].includes(u.view) ? "sidebar-link-active" : ""}`,
						"aria-current": ["apps", "run"].includes(u.view) ? "page" : void 0,
						href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(u.namespace)}`),
						children: [/* @__PURE__ */ v.jsx(k, { name: "grid" }), "Applications"]
					}),
					e.runsEnabled && /* @__PURE__ */ v.jsxs("a", {
						className: `sidebar-link ${u.view === "runs" ? "sidebar-link-active" : ""}`,
						"aria-current": u.view === "runs" ? "page" : void 0,
						href: a(e.basePath, `/webserver/runs?namespace=${encodeURIComponent(u.namespace)}`),
						children: [/* @__PURE__ */ v.jsx(k, { name: "layers" }), "Recorded runs"]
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
					]].map(([t, n, r, i]) => i && /* @__PURE__ */ v.jsxs("a", {
						className: `sidebar-link ${u.view === t ? "sidebar-link-active" : ""}`,
						"aria-current": u.view === t ? "page" : void 0,
						href: a(e.basePath, `/webserver/${t}?namespace=${encodeURIComponent(u.namespace)}`),
						children: [/* @__PURE__ */ v.jsx(k, { name: r }), n]
					}, t)),
					u.view === "logs" && /* @__PURE__ */ v.jsxs("span", {
						className: "sidebar-link sidebar-link-active",
						"aria-current": "page",
						children: [/* @__PURE__ */ v.jsx(k, { name: "terminal" }), "Driver logs"]
					})
				] }),
				/* @__PURE__ */ v.jsxs("div", {
					className: "sidebar-footer",
					children: [/* @__PURE__ */ v.jsxs("span", {
						className: "sidebar-status",
						children: [/* @__PURE__ */ v.jsx(k, { name: "layers" }), "Kubernetes console"]
					}), /* @__PURE__ */ v.jsxs("span", {
						className: "sidebar-version",
						children: ["v", e.version]
					})]
				})
			]
		}), /* @__PURE__ */ v.jsxs("main", {
			className: "console-main",
			children: [/* @__PURE__ */ v.jsx("div", {
				className: "console-content",
				ref: p,
				children: !e.embedded && u.view === "run" && i ? /* @__PURE__ */ v.jsx(i, {
					config: y,
					transport: l
				}, JSON.stringify(e.run)) : !e.embedded && u.view === "submit" && e.submissionEnabled && n ? /* @__PURE__ */ v.jsx(n, { config: y }) : !e.embedded && u.view === "connect" && e.connectEnabled && o ? /* @__PURE__ */ v.jsx(o, {
					config: y,
					onNamespaceChange: b
				}) : u.view === "runs" ? /* @__PURE__ */ v.jsx(er, {
					config: y,
					transport: l,
					namespaceEditable: c,
					onNamespaceChange: b
				}) : u.view === "logs" ? /* @__PURE__ */ v.jsx(wn, {
					config: y,
					transport: l,
					onBack: function() {
						m.current = !0, _(h.current), f({
							view: "apps",
							namespace: u.namespace,
							appId: void 0
						});
					}
				}) : /* @__PURE__ */ v.jsx(ve, {
					Resources: s,
					restoreLogsFor: g,
					onFocusRestored: () => _(void 0),
					config: y,
					transport: l,
					namespaceEditable: c,
					onOpenLogs: function(t) {
						m.current = !0, h.current = t.app_id, f({
							view: "logs",
							namespace: t.namespace || e.namespace,
							appId: t.app_id
						});
					},
					onNamespaceChange: b
				})
			}), /* @__PURE__ */ v.jsxs("footer", {
				className: "console-footer",
				children: [/* @__PURE__ */ v.jsx("span", { children: "Spark on Kubernetes" }), /* @__PURE__ */ v.jsxs("a", {
					href: "https://hussein.awala.fr/spark-on-k8s/",
					target: "_blank",
					rel: "noopener noreferrer",
					children: ["Documentation", /* @__PURE__ */ v.jsx(k, { name: "external" })]
				})]
			})]
		})]
	});
}
// src/standalone.tsx
var nr = document.getElementById("spark-console-root"), rr = document.getElementById("spark-console-config");
if (nr && rr) {
	let e = JSON.parse(rr.textContent || "{}");
	vn.createRoot(nr).render(/* @__PURE__ */ v.jsx(
		// src/SparkConsole.tsx
		function(e) {
			try {
				a(e.config.basePath, "/");
			} catch {
				return /* @__PURE__ */ v.jsx("div", {
					className: "spark-console console-embedded",
					children: /* @__PURE__ */ v.jsx("div", {
						className: "console-content",
						children: /* @__PURE__ */ v.jsx("p", {
							role: "alert",
							children: "The console base path is invalid. Check the deployment configuration."
						})
					})
				});
			}
			return /* @__PURE__ */ v.jsx(tr, { ...e });
		},
		{
			RunView: function({ config: e, transport: t }) {
				return !e.run || e.run.namespace !== e.namespace || e.embedded ? /* @__PURE__ */ v.jsx("p", {
					role: "alert",
					children: "This run link is incomplete."
				}) : /* @__PURE__ */ v.jsx(at, {
					config: e,
					run: e.run,
					transport: t
				}, o(e, e.run));
			},
			ConnectServers: function(e) {
				let { config: t } = e;
				return !t.connectEnabled || t.embedded ? /* @__PURE__ */ v.jsx("p", {
					role: "status",
					children: "Spark Connect is unavailable."
				}) : /* @__PURE__ */ v.jsx(un, { ...e }, JSON.stringify([t.basePath, t.namespace]));
			},
			Submit: function({ config: e }) {
				return e.embedded || !e.submissionEnabled ? null : /* @__PURE__ */ v.jsx(en, { config: e }, JSON.stringify([
					e.basePath,
					e.namespace,
					e.namespaceEditable,
					e.namespaces
				]));
			},
			Resources: tt,
			config: e
		}
	));
}
