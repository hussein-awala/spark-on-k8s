// \0rolldown/runtime.js
var e = (e, t) => () => (t || (e((t = { exports: {} }).exports, t, t.exports), e = null), t.exports), 
// node_modules/react/cjs/react.production.js
t = /* @__PURE__ */ e(((e) => {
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
	function y() {}
	v.prototype.isReactComponent = {}, v.prototype.setState = function(e, t) {
		if (typeof e != "object" && typeof e != "function" && e != null) throw Error("takes an object of state variables to update or a function which returns an object of state variables.");
		this.updater.enqueueSetState(this, e, t, "setState");
	}, v.prototype.forceUpdate = function(e) {
		this.updater.enqueueForceUpdate(this, e, "forceUpdate");
	}, y.prototype = v.prototype;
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
	function D(e) {
		return typeof e == "object" && !!e && e.$$typeof === t;
	}
	var O = /\/+/g;
	function ee(e, t) {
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
		if (c) return o = o(e), c = a === "" ? "." + ee(e, 0) : a, S(o) ? (i = "", c != null && (i = c.replace(O, "$&/") + "/"), k(o, r, i, "", function(e) {
			return e;
		})) : o != null && (D(o) && (o = function(e, t) {
			return E(e.type, t, e.props);
		}(o, i + (o.key == null || e && e.key === o.key ? "" : ("" + o.key).replace(O, "$&/") + "/") + c)), r.push(o)), 1;
		c = 0;
		var l = a === "" ? "." : a + ":";
		if (S(e)) for (var u = 0; u < e.length; u++) a = e[u], s = l + ee(a, u), c += k(a, r, i, s, o);
		else if (typeof (u = function(e) {
			return typeof e != "object" || !e ? null : typeof (e = m && e[m] || e["@@iterator"]) == "function" ? e : null;
		}(e)) == "function") for (e = u.call(e), u = 0; !(a = e.next()).done;) a = a.value, s = l + ee(a, u++), c += k(a, r, i, s, o);
		else if (s === "object") {
			if (typeof e.then == "function") return k(function(e) {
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
			}(e), r, i, a, o);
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
	function te(e) {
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
	var ne = typeof reportError == "function" ? reportError : function(e) {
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
	function j(e) {
		var t = w.T, n = {};
		n.types = t === null ? null : t.types, w.T = n;
		try {
			var r = e(), i = w.S;
			i !== null && i(n, r), typeof r == "object" && r && typeof r.then == "function" && r.then(C, ne);
		} catch (e) {
			ne(e);
		} finally {
			t !== null && n.types !== null && (t.types = n.types), w.T = t;
		}
	}
	function re(e) {
		var t = w.T;
		if (t !== null) {
			var n = t.types;
			n === null ? t.types = [e] : n.indexOf(e) === -1 && n.push(e);
		} else j(re.bind(null, e));
	}
	var ie = {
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
			if (!D(e)) throw Error("React.Children.only expected to receive a single React element child.");
			return e;
		}
	};
	e.Activity = f, e.Children = ie, e.Component = v, e.Fragment = r, e.Profiler = a, e.PureComponent = b, e.StrictMode = i, e.Suspense = l, e.ViewTransition = p, e.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE = w, e.__COMPILER_RUNTIME = {
		__proto__: null,
		c: function(e) {
			return w.H.useMemoCache(e);
		}
	}, e.addTransitionType = re, e.cache = function(e) {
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
	}, e.isValidElement = D, e.lazy = function(e) {
		return {
			$$typeof: d,
			_payload: {
				_status: -1,
				_result: e
			},
			_init: te
		};
	}, e.memo = function(e, t) {
		return {
			$$typeof: u,
			type: e,
			compare: t === void 0 ? null : t
		};
	}, e.startTransition = j, e.unstable_useCacheRefresh = function() {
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
})), 
// node_modules/react/index.js
n = /* @__PURE__ */ e(((e, n) => {
	n.exports = t();
})), 
// src/client.ts
r = n();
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
async function m(e, t) {
	let { application: n, diagnosis: r, incident: i } = await e.json(), a = !t.driver_logs && t.app_id === t.driver_pod;
	if (n?.source !== "kubernetes" || t.driver_uid && n.driver_uid !== t.driver_uid || n.created_at !== t.created_at || n.app_id !== t.app_id || n.driver_logs !== t.driver_logs || n.namespace !== t.namespace || n.driver_pod !== t.driver_pod || !r?.app_id || !a && r.app_id !== t.app_id || r.namespace !== t.namespace || r.driver_pod !== t.driver_pod) throw Error("Diagnostics belong to a different driver. Refresh the application snapshot and try again.");
	return {
		...r,
		incident: t.driver_uid && i?.driver_phase === n.status ? i : void 0
	};
}
function h(e) {
	return !e.sharedId && e.source === "kubernetes" && e.driver_logs && !!e.namespace;
}
function g({ config: e, snapshot: t, enabled: n, paused: i, reload: o, invalidate: s, publish: c }) {
	let { basePath: l, namespace: u } = e, d = r.useRef(!1), f = r.useRef(0), p = r.useRef(null), [m, h] = r.useState(!document.hidden), [g, _] = r.useState(null), v = e.watchEnabled && !e.embedded && n;
	r.useEffect(() => {
		if (!v) return;
		let e = () => h(!document.hidden);
		return e(), document.addEventListener("visibilitychange", e), () => document.removeEventListener("visibilitychange", e);
	}, [v]);
	let y = r.useRef({
		paused: i,
		invalidate: s,
		publish: c
	});
	return r.useLayoutEffect(() => {
		y.current = {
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
		if (!v || !t || t.signal.aborted || !window.EventSource || Date.now() < f.current) return;
		let { signal: e, items: n, version: r } = t;
		function i() {
			y.current.invalidate(), _(e);
		}
		if (!m || p.current === e) {
			i();
			return;
		}
		let o = (
		// src/useApplicationWatch.ts
		function(e, t) {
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
		})(n, u);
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
		let g = !1, b;
		function x() {
			g = !0, d.current = !1, h.close(), window.clearTimeout(b), window.clearTimeout(C);
		}
		function S(t) {
			g || e.aborted || (x(), (t || Date.now() - c < 5e3) && (f.current = Date.now() + 6e4), i());
		}
		let C = window.setTimeout(() => S(!0), 7e4);
		function w() {
			return g || e.aborted ? !0 : y.current.paused ? (x(), i(), !0) : !1;
		}
		return h.onerror = () => S(!0), h.addEventListener("fallback", () => S(!0)), h.addEventListener("reset", () => S(!1)), h.onmessage = ({ data: e }) => {
			if (!w()) {
				try {
					if (!o.apply(e)) return S(!0);
				} catch {
					return S(!0);
				}
				b ??= window.setTimeout(() => {
					b = void 0, w() || y.current.publish([...o.rows.values()]);
				}, 100);
			}
		}, x;
	}, [
		v,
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
})), 
// src/Duration.tsx
v = (/* @__PURE__ */ e(((e, t) => {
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
function D({ start: e }) {
	return /* @__PURE__ */ v.jsx(v.Fragment, { children: E(e, T()) });
}
function O({ app: e }) {
	let t = Date.parse(e.started_at ?? "");
	return Number.isFinite(t) ? e.finished_at ? /* @__PURE__ */ v.jsx(v.Fragment, { children: E(t, Date.parse(e.finished_at)) }) : e.status === "Running" ? /* @__PURE__ */ v.jsx(D, { start: t }) : /* @__PURE__ */ v.jsx(v.Fragment, { children: "—" }) : /* @__PURE__ */ v.jsx(v.Fragment, { children: "—" });
}
// src/SnapshotAge.tsx
function ee({ fetchedAt: e, label: t }) {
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
var k = {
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
function A({ name: e, className: t, style: n }) {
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
		children: /* @__PURE__ */ v.jsx("path", { d: k[e] })
	});
}
function te() {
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
				children: /* @__PURE__ */ v.jsx(A, { name: "close" })
			})]
		}), n]
	});
}
function j(e, t) {
	let n = URL.createObjectURL(new Blob([e], { type: "text/plain;charset=utf-8" })), r = document.createElement("a");
	r.href = n, r.download = t, r.click(), setTimeout(() => URL.revokeObjectURL(n), 0);
}
function re({ text: e, onClose: t }) {
	let n = e.split("\n").slice(0, 1e3).join("\n").slice(0, 1e5), [i, a] = r.useState(n), [o, s] = r.useState(""), [c, l] = r.useState("");
	function u(e) {
		a(e.split("\n").slice(0, 1e3).join("\n").slice(0, 1e5)), l("");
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
					maxLength: 1e5,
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
					onClick: () => j(i, "spark-log-excerpt.txt"),
					children: "Download prepared excerpt"
				})]
			})
		]
	});
}
// src/diagnosticReport.ts
var ie = /* @__PURE__ */ new Set([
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
]), ae = /* @__PURE__ */ new Set([
	"info",
	"warning",
	"error"
]);
function M(e) {
	return Number.isSafeInteger(e) && e >= 0 ? e : null;
}
function oe(e) {
	let t = /* @__PURE__ */ new Map();
	for (let n of e.findings) {
		let e = ie.has(n.code) ? n.code : "unknown", r = ae.has(n.severity) ? n.severity : "unknown", i = `${e}/${r}`, a = t.get(i);
		a ? a.count++ : t.set(i, {
			code: e,
			severity: r,
			count: 1
		});
	}
	return t;
}
var se = /* @__PURE__ */ new Set([
	"Pending",
	"Running",
	"Failed",
	"Succeeded",
	"Unknown"
]), ce = /* @__PURE__ */ new Set([
	"events_denied",
	"events_unavailable",
	"events_limit",
	"executors_denied",
	"executors_unavailable",
	"executors_limit",
	"executor_ownership",
	"unknown"
]), le = /* @__PURE__ */ new Set([
	"verify_image_access",
	"check_scheduler",
	"check_permissions",
	"check_volume",
	"check_memory",
	"check_runtime",
	"inspect_termination",
	"check_coverage",
	"collect_evidence"
]), ue = /* @__PURE__ */ new Set([
	"driver",
	"executor",
	"unknown"
]), de = /* @__PURE__ */ new Set([
	"main",
	"init",
	"other",
	"unknown"
]), fe = /* @__PURE__ */ new Set([
	"current",
	"previous",
	"unknown"
]), pe = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?\+00:00$/;
function N(e) {
	return typeof e == "object" && !!e && !Array.isArray(e);
}
function P(e, t) {
	return Array.isArray(e) && e.length <= t.size && e.every((e) => t.has(e));
}
var me = {
	severity: "",
	start: 0
}, he = {
	error: "Errors",
	warning: "Warnings",
	info: "Info"
};
function ge({ app: e, transport: t }) {
	var n;
	let [i, a] = r.useState(null), [{ severity: o, start: s }, c] = r.useState(me), l = r.useRef(null), [u, f] = r.useState(null), [p, m] = r.useState(!1), [h, g] = r.useState(null), [_, y] = r.useState(0), [b, x] = r.useState(null), [S, C] = r.useState(!1), w = r.useRef(""), T = e.source === "kubernetes" && !!e.driver_pod && !!e.namespace && !!t.diagnoseApp;
	r.useLayoutEffect(() => {
		f(null);
		let n = `${e.namespace}/${e.app_id}/${e.driver_pod}/${e.driver_uid}/${e.created_at}/${e.driver_logs}/${e.source}`;
		if (w.current !== n && (a(null), x(null), w.current = n), g(null), C(T), !T) return;
		let r = new AbortController(), i = window.setTimeout(() => {
			r.abort(), C(!1), g("Diagnostics timed out after 20 seconds. Retry to check the latest pod states and events.");
		}, 2e4);
		return t.diagnoseApp(e, r.signal).then((e) => {
			window.clearTimeout(i), r.signal.aborted || (a(e), c(me), x(/* @__PURE__ */ new Date()), C(!1));
		}, (e) => {
			window.clearTimeout(i), r.signal.aborted || (g(d(e)), C(!1));
		}), () => {
			window.clearTimeout(i), r.abort();
		};
	}, [
		e.app_id,
		e.created_at,
		e.driver_logs,
		e.driver_pod,
		e.driver_uid,
		e.namespace,
		e.source,
		T,
		t,
		_
	]);
	let E = r.useMemo(() => {
		let e = /* @__PURE__ */ new Map();
		if (i && i.findings.length > 25) for (let t of i.findings) {
			if (!Object.hasOwn(he, t.severity)) continue;
			let n = e.get(t.severity);
			n ? n.push(t) : e.set(t.severity, [t]);
		}
		return e;
	}, [i]), D = r.useMemo(() => i && e.driver_uid && !h && !S ? function(e) {
		let t = e.incident;
		if (!N(t) || !N(t.coverage)) return null;
		let { captured_at: n, driver_phase: r, coverage: i, findings: a, next_checks: o } = t, { pods: s, events: c, incomplete: l } = i;
		if (t.schema_version !== 1 || t.operation !== "run_inspect" || t.error !== null || t.output_verification !== "unknown" || typeof n != "string" || !pe.test(n) || !Number.isFinite(Date.parse(n)) || n !== e.collected_at || typeof r != "string" || !se.has(r) || s !== M(e.inspected_pods) || c !== M(e.inspected_events) || typeof l != "boolean" || l !== e.incomplete || !P(i.gaps, ce) || !!i.gaps.length !== l || !P(o, le) || !Array.isArray(a)) return null;
		let u = [], d = oe(e);
		for (let e of a) {
			if (!e || !(ie.has(e.code) || e.code === "unknown") || !(ae.has(e.severity) || e.severity === "unknown") || !ue.has(e.pod_role) || !de.has(e.container_class) || !fe.has(e.attempt) || !M(e.count)) return null;
			let { code: t, severity: n, pod_role: r, container_class: i, attempt: a, count: o } = e, s = `${t}/${n}`, c = d.get(s);
			if (!c || o > c.count) return null;
			c.count -= o, c.count === 0 && d.delete(s), u.push({
				code: t,
				severity: n,
				pod_role: r,
				container_class: i,
				attempt: a,
				count: o
			});
		}
		return d.size ? null : {
			schema_version: 1,
			operation: "run_inspect",
			error: null,
			captured_at: n,
			driver_phase: r,
			output_verification: "unknown",
			coverage: {
				pods: s,
				events: c,
				incomplete: l,
				gaps: i.gaps
			},
			findings: u,
			next_checks: o
		};
	}(i) : null, [
		i,
		e.driver_uid,
		h,
		S
	]), O = u === "redacted" && i ? (n = i, JSON.stringify({
		incomplete: n.incomplete !== !1,
		inspected_pods: M(n.inspected_pods),
		inspected_events: M(n.inspected_events),
		findings: Array.from(oe(n).values())
	}, null, 2)) : null, k = u === "incident" && D ? JSON.stringify(p ? {
		...D,
		captured_at: null
	} : D, null, 2) : null;
	if (!T) return null;
	let A = i?.findings ?? [], te = E.get(o) ?? A, ne = A.length > 25, re = Math.min(s + 25, te.length);
	function ge(e, t = o) {
		c({
			start: e,
			severity: t
		}), l.current?.scrollIntoView({ block: "start" });
	}
	return /* @__PURE__ */ v.jsxs("section", {
		className: "diagnostics",
		"aria-label": "Application diagnostics",
		children: [
			/* @__PURE__ */ v.jsx("h3", { children: "Diagnostics" }),
			/* @__PURE__ */ v.jsx("p", {
				className: "muted",
				children: /* @__PURE__ */ v.jsx(ee, {
					fetchedAt: b,
					label: "Diagnostic snapshot"
				})
			}),
			i && /* @__PURE__ */ v.jsxs("div", {
				className: "app-links",
				children: [
					/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						"aria-disabled": S,
						onClick: () => {
							S || y((e) => e + 1);
						},
						children: "Refresh diagnostics"
					}),
					/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						disabled: S,
						"aria-expanded": u === "redacted",
						onClick: () => f(u === "redacted" ? null : "redacted"),
						children: O ? "Hide preview" : "Preview redacted report"
					}),
					D && /* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						"aria-expanded": u === "incident",
						onClick: () => f(u === "incident" ? null : "incident"),
						children: k ? "Hide incident preview" : "Preview incident report"
					})
				]
			}),
			!i && !h && /* @__PURE__ */ v.jsx("p", {
				role: "status",
				children: "Checking pod states and events…"
			}),
			h && /* @__PURE__ */ v.jsxs("div", {
				className: "notice notice-error",
				role: "alert",
				children: [
					/* @__PURE__ */ v.jsx("p", { children: h }),
					i && /* @__PURE__ */ v.jsx("p", { children: "Previous diagnostic snapshot is still shown." }),
					/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						onClick: () => y((e) => e + 1),
						children: "Retry diagnostics"
					})
				]
			}),
			i && /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
				/* @__PURE__ */ v.jsxs("p", {
					className: "muted",
					children: [
						i.inspected_pods,
						" pods · ",
						i.inspected_events,
						" events inspected"
					]
				}),
				i.incomplete && /* @__PURE__ */ v.jsx("p", {
					className: "notice",
					role: "status",
					children: "Some evidence was unavailable or exceeded collection limits."
				}),
				k && /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
					/* @__PURE__ */ v.jsxs("label", {
						className: "excerpt-label",
						children: ["Incident report JSON", /* @__PURE__ */ v.jsx("textarea", {
							rows: 12,
							value: k,
							readOnly: !0
						})]
					}),
					/* @__PURE__ */ v.jsx("p", {
						className: "muted",
						children: "Review before sharing. This snapshot includes driver phase, evidence gaps, grouped findings and suggested checks. Data output remains unverified. Names, identifiers and free text stay out of the file."
					}),
					/* @__PURE__ */ v.jsxs("div", {
						className: "app-links",
						children: [/* @__PURE__ */ v.jsxs("label", { children: [/* @__PURE__ */ v.jsx("input", {
							type: "checkbox",
							checked: p,
							onChange: (e) => m(e.target.checked)
						}), "Omit capture time"] }), /* @__PURE__ */ v.jsx("button", {
							className: "button button-secondary",
							onClick: () => j(k, "spark-incident.json"),
							children: "Download incident report"
						})]
					})
				] }),
				O && /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
					/* @__PURE__ */ v.jsxs("label", {
						className: "excerpt-label",
						children: ["Redacted diagnostic JSON", /* @__PURE__ */ v.jsx("textarea", {
							rows: 10,
							value: O,
							readOnly: !0
						})]
					}),
					/* @__PURE__ */ v.jsxs("p", {
						className: "muted",
						children: ["Review before sharing. This file includes only counts, collection completeness, finding codes and severities. Names, identifiers and event text stay out of the file.", ne && " Counts include all findings across pages and filters."]
					}),
					/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						onClick: () => j(O, "spark-diagnostics-redacted.json"),
						children: "Download redacted report"
					})
				] }),
				i.findings.length === 0 && /* @__PURE__ */ v.jsx("p", { children: "No specific problems observed in this snapshot." }),
				/* @__PURE__ */ v.jsxs("div", {
					ref: l,
					children: [ne && /* @__PURE__ */ v.jsxs("div", {
						className: "diagnostic-controls",
						children: [
							/* @__PURE__ */ v.jsxs("select", {
								"aria-label": "Filter findings by severity",
								value: o,
								onChange: (e) => ge(0, e.target.value),
								children: [/* @__PURE__ */ v.jsxs("option", {
									value: "",
									children: [
										"All severities (",
										A.length,
										")"
									]
								}), Object.entries(he).map(([e, t]) => {
									let n = E.get(e)?.length;
									return n ? /* @__PURE__ */ v.jsxs("option", {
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
							/* @__PURE__ */ v.jsx("span", {
								className: "muted",
								role: "status",
								children: te.length === 1 ? "1 finding" : `${s + 1}–${re} of ${te.length} findings`
							}),
							te.length > 25 && /* @__PURE__ */ v.jsxs("div", {
								className: "app-links",
								children: [/* @__PURE__ */ v.jsx("button", {
									className: "button button-secondary button-small",
									disabled: s === 0,
									onClick: () => ge(s - 25),
									children: "Previous findings"
								}), /* @__PURE__ */ v.jsx("button", {
									className: "button button-secondary button-small",
									disabled: re === te.length,
									onClick: () => ge(re),
									children: "Next findings"
								})]
							})
						]
					}), te.slice(s, re).map((e, t) => /* @__PURE__ */ v.jsxs("article", {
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
					}, `${e.code}-${e.resource}-${e.container ?? ""}-${t}`))]
				})
			] })
		]
	});
}
var _e = [
	"Running",
	"Pending",
	"Succeeded",
	"Failed",
	"Unknown"
], ve = ["Succeeded", "Failed"], F = new Intl.Collator(void 0, {
	numeric: !0,
	sensitivity: "base"
}), ye = {
	name: "Name",
	app_id: "App ID",
	driver_pod: "Driver pod",
	driver_uid: "Driver UID",
	image: "Image",
	node_name: "Node",
	spark_version: "Spark version"
}, be = Object.keys(ye);
function xe(e) {
	return e === "longest" || e === "shortest";
}
function Se({ status: e }) {
	let t = _e.includes(e) ? e.toLowerCase() : "unknown";
	return /* @__PURE__ */ v.jsxs("span", {
		className: `status-badge status-${t}`,
		children: [/* @__PURE__ */ v.jsx("span", { className: "status-dot" }), e || "Unknown"]
	});
}
function Ce(e) {
	if (!e) return "—";
	let t = new Date(e);
	return Number.isNaN(t.getTime()) ? "—" : t.toLocaleString(void 0, {
		month: "short",
		day: "numeric",
		hour: "2-digit",
		minute: "2-digit"
	});
}
function we({ app: e, config: t, transport: n, onOpenLogs: r }) {
	if (e.sharedId) return null;
	let i = n.sparkUiUrl ? n.sparkUiUrl(e) : a(t.basePath, `/webserver/ui/${encodeURIComponent(e.namespace ?? "")}/${encodeURIComponent(e.app_id)}`), o = n.historyUrl ? n.historyUrl(e) : a(t.basePath, `/webserver/ui-history/history/${encodeURIComponent(e.app_id)}`), c = `${e.name || e.app_id} (${e.app_id})`;
	return /* @__PURE__ */ v.jsxs("div", {
		className: "app-links",
		children: [
			e.driver_logs && e.namespace && (t.embedded ? /* @__PURE__ */ v.jsxs("button", {
				className: "text-link",
				"aria-label": `Logs for ${c}`,
				"data-app-logs": e.app_id,
				onClick: () => r(e),
				children: [/* @__PURE__ */ v.jsx(A, { name: "logs" }), "Logs"]
			}) : /* @__PURE__ */ v.jsxs("a", {
				className: "text-link",
				"aria-label": `Logs for ${c}`,
				href: s(t, e),
				children: [/* @__PURE__ */ v.jsx(A, { name: "logs" }), "Logs"]
			})),
			e.spark_ui_proxy && e.namespace && e.status === "Running" && i && /* @__PURE__ */ v.jsxs("a", {
				className: "text-link",
				"aria-label": `Spark UI for ${c}`,
				href: i,
				target: "_blank",
				rel: "noopener noreferrer",
				children: ["Spark UI", /* @__PURE__ */ v.jsx(A, { name: "external" })]
			}),
			e.spark_history_proxy && o && /* @__PURE__ */ v.jsxs("a", {
				className: "text-link",
				"aria-label": `History for ${c}`,
				href: o,
				target: "_blank",
				rel: "noopener noreferrer",
				children: ["History", /* @__PURE__ */ v.jsx(A, { name: "external" })]
			}),
			!e.driver_logs && !e.spark_ui_proxy && !e.spark_history_proxy && /* @__PURE__ */ v.jsx("span", {
				className: "muted",
				children: "No links available"
			})
		]
	});
}
function Te({ Resources: e, restoreLogsFor: t, onFocusRestored: n, config: i, transport: a, namespaceEditable: o, onOpenLogs: s, onNamespaceChange: l }) {
	let u = r.useRef(null), p = i.namespace, [m, _] = r.useState(i.namespace), [y, b] = r.useState([]), [x, S] = r.useState([]), [C, w] = r.useState(null), [T, E] = r.useState(!0), [D, k] = r.useState(!1), [te, j] = r.useState(null), [re, ie] = r.useState(!1), [ae, M] = r.useState(!1), [oe, se] = r.useState(i.historyEnabled), [ce, le] = r.useState(null), ue = ce?.cursor ? null : ce?.message, [de, fe] = r.useState(null), [pe, N] = r.useState(""), [P, me] = r.useState("all"), [he, Te] = r.useState("all"), [et, tt] = r.useState("default"), [nt, rt] = r.useState(Math.max(0, i.refreshInterval)), [it, at] = r.useState(null), [ot, st] = r.useState(null), [ct, lt] = r.useState(null), [I, ut] = r.useState(null), [dt, ft] = r.useState(!1), [pt, mt] = r.useState(null), [ht, gt] = r.useState(null), _t = r.useRef(null), vt = r.useRef(null), yt = r.useRef(0), bt = r.useRef(!1), L = r.useRef(!1), xt = r.useCallback(async (e) => {
		let t = !!e;
		_t.current?.abort(), j(null);
		let n = new AbortController();
		_t.current = n, bt.current = !0, t || ie(!1), t ? M(!0) : k(!0), le(null);
		try {
			let r = [], i = e, o = t ? 50 : Math.max(50, yt.current), s = /* @__PURE__ */ new Set(), c = null, l = null;
			do {
				let e = await a.listApps({
					namespace: p,
					limit: 50,
					cursor: i,
					signal: n.signal
				});
				if (i ? l !== e.resource_version && (l = null) : l = e.resource_version ?? null, r.push(...e.items), c = e.next_cursor, t || !c || r.length >= o) break;
				if (s.has(c)) throw Error("The server returned a repeated page. Please refresh and try again.");
				s.add(c), i = c;
			} while (!n.signal.aborted);
			if (n.signal.aborted) return;
			t || ie(!0), !t && !c && l && j({
				items: r,
				version: l,
				signal: n.signal
			}), b((e) => {
				let n = t ? [...e, ...r] : r;
				return yt.current = n.length, n;
			}), w(c), at(/* @__PURE__ */ new Date());
		} catch (t) {
			if (!n.signal.aborted) {
				let n = t instanceof f && [400, 410].includes(t.status);
				n && w(null), le({
					message: d(t),
					cursor: n ? void 0 : e
				});
			}
		} finally {
			_t.current === n && !n.signal.aborted && (bt.current = !1, E(!1), k(!1), M(!1));
		}
	}, [p, a]), R = r.useCallback(async () => {
		if (vt.current?.abort(), !i.historyEnabled) {
			S([]), se(!1);
			return;
		}
		let e = new AbortController();
		vt.current = e, L.current = !0, se(!0), fe(null);
		try {
			let t = await a.listHistory({ signal: e.signal });
			e.signal.aborted || (S(t), st(/* @__PURE__ */ new Date()));
		} catch (t) {
			e.signal.aborted || fe(d(t));
		} finally {
			vt.current === e && (L.current = !1), e.signal.aborted || se(!1);
		}
	}, [i.historyEnabled, a]);
	r.useEffect(() => {
		_(i.namespace);
	}, [i.namespace]), r.useEffect(() => (yt.current = 0, b([]), w(null), lt(null), at(null), E(!0), xt(), () => _t.current?.abort()), [xt]), r.useEffect(() => (R(), () => vt.current?.abort()), [R]);
	let St = !!i.stopRefreshWhenFinished && y.length > 0 && y.every((e) => ve.includes(e.status)), Ct = g({
		config: i,
		snapshot: te,
		enabled: nt > 0 && !St,
		paused: !!(ct || I),
		reload: xt,
		invalidate() {
			j(null), ie(!1), (ct || I) && le({ message: "The live snapshot is out of date." });
		},
		publish(e) {
			yt.current = e.length, b(e), at(/* @__PURE__ */ new Date());
		}
	});
	r.useEffect(() => {
		if (!nt || ct || I || St) return;
		let e = window.setInterval(() => {
			!document.hidden && !bt.current && (Ct.current || xt(), L.current || R());
		}, nt * 1e3);
		return () => window.clearInterval(e);
	}, [
		nt,
		xt,
		R,
		ct,
		I,
		St,
		Ct
	]), r.useEffect(() => {
		if (!t || T) return;
		let e = Array.from(u.current?.querySelectorAll("[data-app-logs]") ?? []).find((e) => e.dataset.appLogs === t);
		e ? e.focus() : (u.current?.querySelector("h1")?.focus(), gt("The previous application's Logs control is unavailable. Applications are shown.")), n?.();
	}, [
		t,
		T,
		n
	]);
	let wt = r.useMemo(() => function(e, t) {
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
	}(y, x), [y, x]), Tt = r.useMemo(() => function(e, t) {
		if (t === "default") return e;
		if (t === "name-asc" || t === "name-desc") {
			let n = t === "name-asc" ? 1 : -1;
			return [...e].sort((e, t) => !e.name || !t.name ? Number(!e.name) - Number(!t.name) : n * F.compare(e.name, t.name));
		}
		let n = Date.now(), r = xe(t), i = t === "newest" || t === "longest" ? -1 : 1;
		return e.map((e) => ({
			app: e,
			time: r ? function(e, t) {
				let n = Date.parse(e.started_at ?? ""), r = e.finished_at ? Date.parse(e.finished_at) : e.status === "Running" ? t : NaN;
				return r >= n ? r - n : NaN;
			}(e, n) : Date.parse(e.created_at ?? "")
		})).sort((e, t) => Number.isNaN(e.time) || Number.isNaN(t.time) ? Number(Number.isNaN(e.time)) - Number(Number.isNaN(t.time)) : i * (e.time - t.time)).map(({ app: e }) => e);
	}(wt, et), [wt, et]), Et = r.useMemo(() => {
		let e = pe.trim().toLowerCase(), t = P === "all" ? be : [P];
		return Tt.filter((n) => (he === "all" || n.status === he) && (!e || t.some((t) => n[t]?.toLowerCase().includes(e))));
	}, [
		Tt,
		pe,
		P,
		he
	]), z = wt.find((e) => e.rowKey === ct);
	r.useEffect(() => {
		z || !ct || T || D || oe || (lt(null), u.current?.querySelector("h1")?.focus(), gt("The selected application is no longer listed. Its details were closed."));
	}, [
		ct,
		z,
		T,
		D,
		oe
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
		nt
	])].sort((e, t) => e - t), nn = I && z && h(z) && z.app_id === I.app.app_id && z.namespace === I.app.namespace && z.namespace === p && z.driver_uid === I.app.driver_uid && z.driver_pod === I.app.driver_pod && z.created_at === I.app.created_at && (I.action === "kill" ? i.allowKill && z.status === "Running" : i.allowDelete), rn = nn && re && !D && !ae;
	async function an() {
		if (I?.app.namespace && rn && !dt) {
			ft(!0), mt(null);
			try {
				let { app: e, action: t } = I;
				t === "kill" ? await a.killApp(e.namespace, e.app_id, e.driver_uid) : await a.deleteApp(e.namespace, e.app_id, e.driver_uid), gt(t === "kill" ? `Stop requested for ${e.name || e.app_id}.` : `Deletion requested for ${e.name || e.app_id}.`), ut(null), t === "delete" && lt(null), xt();
			} catch (e) {
				e instanceof f && [404, 409].includes(e.status) ? (ie(!1), le({ message: d(e) })) : mt(d(e));
			} finally {
				ft(!1);
			}
		}
	}
	function on(e, t) {
		mt(null), ut({
			app: e,
			action: t,
			fetchedAt: e.source === "history" ? ot : it
		});
	}
	return /* @__PURE__ */ v.jsxs("div", {
		ref: u,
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
					disabled: D || ae,
					onClick: () => {
						xt(), R();
					},
					children: [/* @__PURE__ */ v.jsx(A, {
						name: "refresh",
						className: D ? "spinning" : ""
					}), D && !T ? "Refreshing…" : "Refresh"]
				})]
			}),
			/* @__PURE__ */ v.jsxs("div", {
				className: "scope-bar",
				children: [o && i.namespaces?.length ? /* @__PURE__ */ v.jsxs("div", {
					className: "namespace-form",
					children: [/* @__PURE__ */ v.jsxs("label", {
						htmlFor: "console-namespace",
						children: [/* @__PURE__ */ v.jsx(A, { name: "layers" }), "Namespace"]
					}), /* @__PURE__ */ v.jsx("select", {
						id: "console-namespace",
						value: p,
						onChange: (e) => l(e.target.value),
						children: i.namespaces.map((e) => /* @__PURE__ */ v.jsx("option", {
							value: e,
							children: e
						}, e))
					})]
				}) : o ? /* @__PURE__ */ v.jsxs("form", {
					className: "namespace-form",
					onSubmit: (e) => {
						e.preventDefault(), m.trim() && l(m.trim());
					},
					children: [
						/* @__PURE__ */ v.jsxs("label", {
							htmlFor: "console-namespace",
							children: [/* @__PURE__ */ v.jsx(A, { name: "layers" }), "Namespace"]
						}),
						/* @__PURE__ */ v.jsx("input", {
							id: "console-namespace",
							value: m,
							onChange: (e) => _(e.target.value),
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
							disabled: !m.trim() || m.trim() === p,
							children: ["Apply", /* @__PURE__ */ v.jsx(A, { name: "arrow" })]
						})
					]
				}) : /* @__PURE__ */ v.jsxs("span", {
					className: "namespace-label",
					children: [
						/* @__PURE__ */ v.jsx(A, { name: "layers" }),
						"Namespace ",
						/* @__PURE__ */ v.jsx("strong", { children: p })
					]
				}), /* @__PURE__ */ v.jsx("div", {
					className: "refresh-settings",
					children: St ? /* @__PURE__ */ v.jsx("span", { children: "Auto-refresh ended" }) : /* @__PURE__ */ v.jsxs(v.Fragment, { children: [/* @__PURE__ */ v.jsx("label", {
						htmlFor: "console-refresh",
						children: "Auto-refresh"
					}), /* @__PURE__ */ v.jsx("select", {
						id: "console-refresh",
						value: nt,
						onChange: (e) => rt(Number(e.target.value)),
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
					"aria-pressed": he === e,
					title: e === "all" || he === e ? "Show all statuses" : `Filter by status: ${e}`,
					onClick: () => Te(he === e ? "all" : e),
					children: [
						/* @__PURE__ */ v.jsxs("span", {
							className: "stat-label",
							children: [e === "all" ? "Loaded applications" : e, e === "all" ? /* @__PURE__ */ v.jsx(A, { name: "layers" }) : /* @__PURE__ */ v.jsx("span", { className: `stat-marker marker-${e.toLowerCase()}` })]
						}),
						/* @__PURE__ */ v.jsx("strong", { children: T ? "—" : e === "all" ? wt.length : en.get(e) ?? 0 }),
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
				children: [/* @__PURE__ */ v.jsx(A, { name: "clock" }), /* @__PURE__ */ v.jsxs("span", { children: [/* @__PURE__ */ v.jsx("strong", { children: "Live refresh ended." }), " The application has finished, so this view no longer updates automatically. Use Refresh to check its latest state."] })]
			}),
			ht && /* @__PURE__ */ v.jsxs("div", {
				className: "notice notice-success",
				role: "status",
				children: [
					/* @__PURE__ */ v.jsx(A, { name: "check" }),
					/* @__PURE__ */ v.jsx("span", { children: ht }),
					/* @__PURE__ */ v.jsx("button", {
						className: "icon-button",
						"aria-label": "Dismiss notification",
						onClick: () => gt(null),
						children: /* @__PURE__ */ v.jsx(A, { name: "close" })
					})
				]
			}),
			ce && /* @__PURE__ */ v.jsxs("div", {
				className: "notice notice-error",
				role: "alert",
				children: [
					/* @__PURE__ */ v.jsx(A, { name: "alert" }),
					/* @__PURE__ */ v.jsxs("span", { children: [
						/* @__PURE__ */ v.jsx("strong", { children: ce.cursor ? "The next page could not be loaded." : "Applications could not be refreshed." }),
						" ",
						ce.message
					] }),
					/* @__PURE__ */ v.jsx("button", {
						className: "text-link",
						onClick: () => void xt(ce.cursor),
						children: "Try again"
					})
				]
			}),
			i.embedded && i.partialSubmission && /* @__PURE__ */ v.jsxs("div", {
				className: "notice notice-warning",
				role: "status",
				children: [/* @__PURE__ */ v.jsx(A, { name: "alert" }), /* @__PURE__ */ v.jsxs("span", { children: [/* @__PURE__ */ v.jsx("strong", { children: "Submission failed after driver creation." }), " The driver may still be running. Check the task log, driver status and application output before retrying."] })]
			}),
			de && /* @__PURE__ */ v.jsxs("div", {
				className: "notice notice-warning",
				role: "status",
				children: [
					/* @__PURE__ */ v.jsx(A, { name: "alert" }),
					/* @__PURE__ */ v.jsxs("span", { children: [
						/* @__PURE__ */ v.jsx("strong", { children: "History is unavailable." }),
						" Live applications are still shown. ",
						de
					] }),
					/* @__PURE__ */ v.jsx("button", {
						className: "text-link",
						onClick: () => void R(),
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
								/* @__PURE__ */ v.jsxs("div", {
									className: "workload-search",
									children: [/* @__PURE__ */ v.jsxs("select", {
										"aria-label": "Search field",
										value: P,
										onChange: (e) => me(e.target.value),
										children: [/* @__PURE__ */ v.jsx("option", {
											value: "all",
											children: "All fields"
										}), be.map((e) => /* @__PURE__ */ v.jsx("option", {
											value: e,
											children: ye[e]
										}, e))]
									}), /* @__PURE__ */ v.jsxs("label", {
										className: "search-field",
										children: [
											/* @__PURE__ */ v.jsx(A, { name: "search" }),
											/* @__PURE__ */ v.jsx("span", {
												className: "sr-only",
												children: "Search loaded applications"
											}),
											/* @__PURE__ */ v.jsx("input", {
												type: "search",
												placeholder: P === "all" ? "Search applications…" : `Search ${ye[P]}…`,
												value: pe,
												onChange: (e) => N(e.target.value)
											})
										]
									})]
								}),
								/* @__PURE__ */ v.jsxs("label", {
									className: "status-select",
									children: [/* @__PURE__ */ v.jsx("span", {
										className: "sr-only",
										children: "Filter by status"
									}), /* @__PURE__ */ v.jsxs("select", {
										value: he,
										onChange: (e) => Te(e.target.value),
										children: [/* @__PURE__ */ v.jsx("option", {
											value: "all",
											children: "All statuses"
										}), _e.map((e) => /* @__PURE__ */ v.jsx("option", {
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
										value: et,
										onChange: (e) => tt(e.target.value),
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
											}),
											/* @__PURE__ */ v.jsx("option", {
												value: "longest",
												children: "Longest runtime"
											}),
											/* @__PURE__ */ v.jsx("option", {
												value: "shortest",
												children: "Shortest runtime"
											})
										]
									})]
								})
							]
						})]
					}),
					T ? /* @__PURE__ */ v.jsxs("div", {
						className: "empty-state",
						role: "status",
						children: [
							/* @__PURE__ */ v.jsx("span", { className: "loading-ring" }),
							/* @__PURE__ */ v.jsx("h3", { children: "Loading applications" }),
							/* @__PURE__ */ v.jsxs("p", { children: [
								"Checking the workloads in ",
								p,
								"."
							] })
						]
					}) : Et.length === 0 ? /* @__PURE__ */ v.jsxs("div", {
						className: "empty-state",
						children: [
							/* @__PURE__ */ v.jsx("div", {
								className: "empty-icon",
								children: /* @__PURE__ */ v.jsx(A, { name: pe || he !== "all" ? "search" : "layers" })
							}),
							/* @__PURE__ */ v.jsx("h3", { children: pe || he !== "all" ? "No matching applications" : ue ? "Applications are unavailable" : "A little quiet here" }),
							/* @__PURE__ */ v.jsx("p", { children: pe || he !== "all" ? "Try a different search or status. Filters apply to loaded applications." : ue ? "Try refreshing the list when the connection is available." : `No applications have been found in ${p}${i.historyEnabled ? " or the loaded history" : ""}.` }),
							(pe || he !== "all") && /* @__PURE__ */ v.jsx("button", {
								className: "button button-secondary",
								onClick: () => {
									N(""), me("all"), Te("all");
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
										p,
										"; archived applications may have no namespace."
									]
								}),
								/* @__PURE__ */ v.jsx("thead", { children: /* @__PURE__ */ v.jsxs("tr", { children: [
									/* @__PURE__ */ v.jsxs("th", {
										scope: "col",
										"aria-sort": et === "name-asc" || et === "shortest" ? "ascending" : et === "name-desc" || et === "longest" ? "descending" : void 0,
										children: ["Application", xe(et) && " · Runtime"]
									}),
									/* @__PURE__ */ v.jsx("th", {
										scope: "col",
										children: "Status"
									}),
									/* @__PURE__ */ v.jsx("th", {
										scope: "col",
										className: "column-created",
										"aria-sort": et === "newest" ? "descending" : et === "oldest" ? "ascending" : void 0,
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
										onClick: () => lt(e.rowKey),
										children: e.name || e.app_id
									}), /* @__PURE__ */ v.jsxs("div", {
										className: "application-meta",
										children: [
											/* @__PURE__ */ v.jsx("span", {
												className: "mono",
												title: e.app_id,
												children: e.app_id
											}),
											xe(et) && /* @__PURE__ */ v.jsxs("span", {
												className: "muted",
												children: [
													/* @__PURE__ */ v.jsx(O, { app: e }),
													" ",
													e.status === "Running" && !e.finished_at ? "elapsed" : "runtime"
												]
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
									/* @__PURE__ */ v.jsx("td", { children: /* @__PURE__ */ v.jsx(Se, { status: e.status }) }),
									/* @__PURE__ */ v.jsxs("td", {
										className: "column-created",
										children: [/* @__PURE__ */ v.jsx("time", {
											dateTime: e.created_at || void 0,
											title: e.created_at || void 0,
											children: Ce(e.created_at)
										}), !xe(et) && e.started_at && (e.finished_at || e.status === "Running") && /* @__PURE__ */ v.jsxs("span", {
											className: "muted cell-secondary",
											children: [
												/* @__PURE__ */ v.jsx(O, { app: e }),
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
									}), /* @__PURE__ */ v.jsx(we, {
										app: e,
										config: i,
										transport: a,
										onOpenLogs: s
									})] }),
									/* @__PURE__ */ v.jsx("td", { children: /* @__PURE__ */ v.jsx("button", {
										className: "icon-button",
										"aria-label": `View details for ${e.name || e.app_id}`,
										onClick: () => lt(e.rowKey),
										children: /* @__PURE__ */ v.jsx(A, { name: "arrow" })
									}) })
								] }, e.rowKey)) })
							]
						})
					}),
					/* @__PURE__ */ v.jsxs("div", {
						className: "table-footer",
						children: [/* @__PURE__ */ v.jsxs("span", { children: [T ? "Loading…" : `Showing ${Et.length} of ${wt.length} loaded applications`, oe && !T ? " · Loading history…" : ""] }), C && /* @__PURE__ */ v.jsxs("button", {
							className: "button button-secondary button-small",
							disabled: ae || D,
							onClick: () => void xt(C),
							children: [ae ? "Loading…" : "Load more", /* @__PURE__ */ v.jsx(A, { name: "arrow" })]
						})]
					})
				]
			}),
			/* @__PURE__ */ v.jsxs("div", {
				className: "page-footnote",
				children: [/* @__PURE__ */ v.jsxs("span", { children: [/* @__PURE__ */ v.jsx(A, { name: "clock" }), /* @__PURE__ */ v.jsx(ee, {
					fetchedAt: it,
					label: "Application list"
				})] }), /* @__PURE__ */ v.jsx("span", { children: "Counts reflect loaded applications, not the entire cluster." })]
			}),
			z && !I && /* @__PURE__ */ v.jsxs(ne, {
				title: z.name || z.app_id,
				onClose: () => lt(null),
				children: [
					/* @__PURE__ */ v.jsxs("div", {
						className: "detail-summary",
						children: [/* @__PURE__ */ v.jsx(Se, { status: z.status }), /* @__PURE__ */ v.jsx("span", {
							className: "source-label",
							children: z.source === "history" ? i.embedded ? "Driver removed · task reference" : "Archived application" : "Kubernetes application"
						})]
					}),
					/* @__PURE__ */ v.jsxs("p", {
						className: "muted",
						children: [
							/* @__PURE__ */ v.jsx(ee, {
								fetchedAt: z.source === "history" ? ot : it,
								label: "Application snapshot"
							}),
							" ",
							St ? "Auto-refresh ended because the application finished." : nt > 0 ? "Auto-refresh paused while details are open." : "Auto-refresh is off."
						]
					}),
					/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						"aria-disabled": D || oe,
						onClick: () => {
							D || oe || (xt(), R());
						},
						children: "Refresh application snapshot"
					}),
					(z.source === "history" ? de : ue) && /* @__PURE__ */ v.jsx("p", {
						role: "alert",
						children: "Snapshot refresh failed. Previous application data is still shown."
					}),
					z.sharedId && /* @__PURE__ */ v.jsx("p", {
						className: "notice notice-warning",
						role: "status",
						children: "Multiple drivers share this application ID. Logs, Spark UI, history, Stop and Delete need a unique ID."
					}),
					/* @__PURE__ */ v.jsx(Ee, { selected: z }),
					/* @__PURE__ */ v.jsxs("div", {
						className: "detail-links",
						children: [!i.embedded && z.source === "kubernetes" && z.driver_logs && z.driver_uid && z.driver_pod && z.namespace && /* @__PURE__ */ v.jsxs("a", {
							className: "text-link",
							href: c(i, {
								namespace: z.namespace,
								app_id: z.app_id,
								driver_pod: z.driver_pod,
								driver_uid: z.driver_uid
							}),
							children: ["View this run ", /* @__PURE__ */ v.jsx(A, { name: "arrow" })]
						}), /* @__PURE__ */ v.jsx(we, {
							app: z,
							config: i,
							transport: a,
							onOpenLogs: s
						})]
					}),
					!i.embedded && e && z.source === "kubernetes" && z.driver_uid && /* @__PURE__ */ v.jsx(e, {
						app: z,
						config: i
					}, z.driver_uid),
					/* @__PURE__ */ v.jsx(ge, {
						app: z,
						transport: a
					}),
					h(z) && (i.allowKill && z.status === "Running" || i.allowDelete) && /* @__PURE__ */ v.jsxs("div", {
						className: "dialog-actions destructive-actions",
						children: [i.allowKill && z.status === "Running" && /* @__PURE__ */ v.jsxs("button", {
							className: "button button-secondary",
							onClick: () => on(z, "kill"),
							children: [/* @__PURE__ */ v.jsx(A, { name: "stop" }), "Stop application"]
						}), i.allowDelete && /* @__PURE__ */ v.jsxs("button", {
							className: "button button-danger-outline",
							onClick: () => on(z, "delete"),
							children: [/* @__PURE__ */ v.jsx(A, { name: "trash" }), "Delete application"]
						})]
					})
				]
			}),
			I && /* @__PURE__ */ v.jsxs(ne, {
				title: I.action === "kill" ? "Stop this application?" : "Delete this application?",
				onClose: () => {
					dt || ut(null);
				},
				className: "confirmation-dialog",
				children: [
					/* @__PURE__ */ v.jsx("div", {
						className: "confirmation-icon",
						children: /* @__PURE__ */ v.jsx(A, { name: I.action === "kill" ? "stop" : "trash" })
					}),
					/* @__PURE__ */ v.jsxs("p", { children: [
						/* @__PURE__ */ v.jsx("strong", { children: I.app.name || I.app.app_id }),
						" ",
						"in ",
						/* @__PURE__ */ v.jsx("strong", { children: I.app.namespace })
					] }),
					/* @__PURE__ */ v.jsxs("p", {
						className: "mono",
						children: [
							"Application ID: ",
							I.app.app_id,
							" · Driver pod:",
							" ",
							I.app.driver_pod || "Unknown"
						]
					}),
					/* @__PURE__ */ v.jsxs("p", {
						className: "muted",
						children: [
							/* @__PURE__ */ v.jsx(ee, {
								fetchedAt: I.fetchedAt,
								label: "Application snapshot"
							}),
							" ",
							"Auto-refresh paused during confirmation."
						]
					}),
					/* @__PURE__ */ v.jsx("p", {
						className: "muted",
						children: I.action === "kill" ? "This stops the running driver. The application will stop processing, and its existing resources remain available for inspection." : "This removes the driver pod and its dependent resources. This action cannot be undone."
					}),
					!dt && !nn && /* @__PURE__ */ v.jsx("p", {
						role: "alert",
						children: "The driver or available actions changed. Review the current application before trying again."
					}),
					!dt && nn && !D && !re && /* @__PURE__ */ v.jsxs("p", {
						role: "alert",
						children: [
							"Snapshot refresh failed. ",
							ue,
							" Cancel and refresh the application snapshot before trying again."
						]
					}),
					pt && /* @__PURE__ */ v.jsx("div", {
						className: "notice notice-error",
						role: "alert",
						children: pt
					}),
					/* @__PURE__ */ v.jsxs("div", {
						className: "dialog-actions",
						children: [/* @__PURE__ */ v.jsx("button", {
							className: "button button-secondary",
							disabled: dt,
							onClick: () => ut(null),
							children: "Cancel"
						}), /* @__PURE__ */ v.jsx("button", {
							className: "button button-danger",
							disabled: dt || !rn,
							onClick: () => void an(),
							children: dt ? "Working…" : I.action === "kill" ? "Stop application" : "Delete application"
						})]
					})
				]
			})
		]
	});
}
function Ee({ selected: e }) {
	return /* @__PURE__ */ v.jsxs("dl", {
		className: "detail-grid",
		children: [[
			["Application ID", e.app_id],
			["Namespace", e.namespace || "Unknown · archived application"],
			["Created", Ce(e.created_at)],
			["Driver pod", e.driver_pod],
			["Image", e.image],
			["Spark version", e.spark_version],
			["Node", e.node_name],
			["Started", e.started_at && new Date(e.started_at).toLocaleString()],
			["Finished", e.finished_at && new Date(e.finished_at).toLocaleString()]
		].map(([e, t]) => /* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: e }), /* @__PURE__ */ v.jsx("dd", { children: t || "—" })] }, e)), /* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Duration" }), /* @__PURE__ */ v.jsx("dd", { children: /* @__PURE__ */ v.jsx(O, { app: e }) })] })]
	});
}
// src/Resources.tsx
var et = new Intl.NumberFormat(void 0, { maximumSignificantDigits: 4 });
function tt(e, t, n = 1) {
	let r = 0, i = 0;
	for (let { requests: a, attempt_hours: o } of e) {
		let e = a[t];
		e !== null && o !== null && (r += e * o / n, i++);
	}
	return {
		amount: i ? r : null,
		complete: i === e.length,
		label: i ? `${et.format(r)} (${i}/${e.length})` : "Unavailable"
	};
}
function nt(e) {
	let t = e.trim();
	return t ? t.length <= 24 && /^(?:\d+(?:\.\d*)?|\.\d+)$/.test(t) ? Number(t) : NaN : null;
}
function rt({ cpu: e, memory: t, partial: n }) {
	let [i, a] = r.useState(""), [o, s] = r.useState(""), c = nt(i), l = nt(o), u = c != null && e.amount != null ? c * e.amount : null, d = l != null && t.amount != null ? l * t.amount : null, f = n || !e.complete || !t.complete || u == null || d == null;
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
				et.format((u ?? 0) + (d ?? 0))
			] }), /* @__PURE__ */ v.jsxs("span", { children: [
				"CPU ",
				u == null ? "excluded" : et.format(u),
				" · Memory",
				" ",
				d == null ? "excluded" : et.format(d)
			] })] }) })
		]
	});
}
function it(e) {
	let t = null;
	for (let { usage: n, limits: r, name: i } of e.containers) {
		if (n?.memory_mib == null || !r.memory_mib) continue;
		let e = n.memory_mib / r.memory_mib;
		(!t || e > t.fraction) && (t = {
			fraction: e,
			name: i
		});
	}
	return t;
}
function at(e) {
	let t = it(e);
	return t != null && t.fraction >= .9;
}
function ot(e) {
	return e.reasons.some((e) => e.includes("OOMKilled"));
}
function st(e) {
	return e.containers.some(({ usage: e, requests: t }) => e?.cpu_cores != null && !!t.cpu_cores && e.cpu_cores > t.cpu_cores);
}
function ct({ pods: e, incomplete: t }) {
	let n = e.flatMap((e) => e.containers), r = tt(n, "cpu_cores"), i = tt(n, "memory_mib", 1024), a = e.some(ot), o = e.some(at), s = e.some(st), c = n.some(({ usage: e, requests: t }) => e?.cpu_cores != null && !!t.cpu_cores && e.cpu_cores < t.cpu_cores * .25);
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
			/* @__PURE__ */ v.jsx(rt, {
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
function lt({ container: e, metric: t }) {
	let n = e.usage?.[t], r = e.requests[t], i = e.limits[t], a = n != null && r ? n / r * 100 : null;
	return /* @__PURE__ */ v.jsxs("div", { children: [
		/* @__PURE__ */ v.jsx("span", { children: t === "cpu_cores" ? "CPU cores" : "Memory MiB" }),
		/* @__PURE__ */ v.jsxs("strong", { children: [
			n == null ? "—" : et.format(n),
			" /",
			" ",
			r == null ? "—" : et.format(r)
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
				a == null ? "" : `${et.format(a)}% of request · `,
				"Limit",
				" ",
				i == null ? "—" : et.format(i)
			]
		})
	] });
}
var I = [
	{
		label: "All pods",
		matches: () => !0
	},
	{
		label: "Memory ≥ 90% of limit",
		matches: at
	},
	{
		label: "Memory kills",
		matches: ot
	},
	{
		label: "CPU over request",
		matches: st
	},
	{
		label: "Awaiting a node",
		matches: (e) => e.phase === "Pending" && !e.node,
		hint: "These pending pods have no assigned node. Check Diagnostics for scheduler events."
	},
	{
		label: "Restarted",
		matches: (e) => e.restarts != null && e.restarts > 0,
		hint: "Check previous exit reasons and container logs for repeated failures."
	},
	{
		label: "Failed",
		matches: (e) => e.phase === "Failed"
	},
	{
		label: "Missing usage",
		matches: (e) => e.phase === "Running" && e.containers.some(({ usage: e }) => e?.cpu_cores == null || e.memory_mib == null),
		hint: "Running pods with missing CPU or memory samples. Check metrics access or retry after the next sampling interval."
	}
];
function ut({ pod: e, highlight: t }) {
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
			t && /* @__PURE__ */ v.jsx("strong", {
				className: "resource-highlight",
				children: t
			}),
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
				children: [/* @__PURE__ */ v.jsx(lt, {
					container: e,
					metric: "cpu_cores"
				}), /* @__PURE__ */ v.jsx(lt, {
					container: e,
					metric: "memory_mib"
				})]
			})] }, e.name))
		]
	});
}
function dt({ pods: e }) {
	let [t, n] = r.useState(""), [i, a] = r.useState(I[0]), [o, s] = r.useState("snapshot"), c = t.trim().toLowerCase(), l = e.filter((e) => i.matches(e) && [
		e.name,
		e.role,
		e.node,
		e.phase,
		...e.reasons
	].some((e) => e?.toLowerCase().includes(c))).map((e) => ({
		pod: e,
		...function(e, t) {
			if (t === "cpu") {
				let t = function(e) {
					let t = 0;
					for (let { usage: n } of e.containers) {
						if (n?.cpu_cores == null) return null;
						t += n.cpu_cores;
					}
					return e.containers.length ? t : null;
				}(e);
				return {
					value: t,
					label: t == null ? "Total CPU unavailable" : `Total CPU · ${et.format(t)} ${t === 1 ? "core" : "cores"}`
				};
			}
			let n = it(e), r = n ? `Highest measured pressure · ${n.name} · ${et.format(n.fraction * 100)}% of memory limit` : "Memory pressure unavailable";
			return t === "memory" ? {
				value: n?.fraction ?? null,
				label: r
			} : {
				value: t === "restarts" ? e.restarts : null,
				label: n && n.fraction >= .9 ? r : null
			};
		}(e, o)
	}));
	return o !== "snapshot" && l.sort((e, t) => (t.value ?? -1) - (e.value ?? -1)), /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
		e.length > 1 && /* @__PURE__ */ v.jsxs("div", {
			className: "resource-controls",
			children: [
				/* @__PURE__ */ v.jsx("input", {
					type: "search",
					"aria-label": "Filter pod details",
					placeholder: "Pod, role, node, phase or reason",
					value: t,
					onChange: (e) => n(e.target.value)
				}),
				/* @__PURE__ */ v.jsxs("label", { children: ["Pod filter", /* @__PURE__ */ v.jsx("select", {
					value: i.label,
					onChange: (e) => a(I[e.target.selectedIndex]),
					children: I.map((t) => /* @__PURE__ */ v.jsxs("option", {
						value: t.label,
						children: [
							t.label,
							" (",
							e.filter(t.matches).length,
							")"
						]
					}, t.label))
				})] }),
				/* @__PURE__ */ v.jsxs("label", { children: ["Sort pods", /* @__PURE__ */ v.jsxs("select", {
					value: o,
					onChange: (e) => s(e.target.value),
					children: [
						/* @__PURE__ */ v.jsx("option", {
							value: "snapshot",
							children: "Snapshot order"
						}),
						/* @__PURE__ */ v.jsx("option", {
							value: "memory",
							children: "Memory pressure ↓"
						}),
						/* @__PURE__ */ v.jsx("option", {
							value: "cpu",
							children: "CPU usage in cores ↓"
						}),
						/* @__PURE__ */ v.jsx("option", {
							value: "restarts",
							children: "Restarts ↓"
						})
					]
				})] })
			]
		}),
		(c || i !== I[0] || o !== "snapshot") && /* @__PURE__ */ v.jsxs("div", {
			className: "muted",
			role: "status",
			children: [
				/* @__PURE__ */ v.jsxs("p", { children: [
					l.length,
					" of ",
					e.length,
					" pods match. Estimates include all inspected pods."
				] }),
				l.length > 0 && i.hint && /* @__PURE__ */ v.jsx("p", { children: i.hint }),
				o !== "snapshot" && /* @__PURE__ */ v.jsx("p", { children: "Highest first. Unavailable values appear last." })
			]
		}),
		l.map(({ pod: e, label: t }) => /* @__PURE__ */ v.jsx(ut, {
			pod: e,
			highlight: t
		}, e.uid))
	] });
}
function ft({ url: e, app: t }) {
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
				/* @__PURE__ */ v.jsx(ct, {
					pods: a.pods,
					incomplete: a.incomplete
				}),
				/* @__PURE__ */ v.jsx(dt, { pods: a.pods })
			] })
		]
	});
}
function pt({ config: e, app: t }) {
	if (e.embedded || t.source !== "kubernetes" || !t.namespace || !t.driver_pod || !t.driver_uid) return null;
	let n = new URLSearchParams({ driver_uid: t.driver_uid }), r = a(e.basePath, `/webserver/api/apps/${encodeURIComponent(t.namespace)}/pods/${encodeURIComponent(t.driver_pod)}/resources?${n}`);
	return /* @__PURE__ */ v.jsx(ft, {
		url: r,
		app: t
	}, r);
}
// src/RunReceipt.tsx
function mt({ run: e }) {
	let { namespace: t, app_id: n, driver_pod: r, driver_uid: i } = e;
	return /* @__PURE__ */ v.jsxs("button", {
		className: "button button-secondary",
		onClick: function() {
			j(JSON.stringify({
				schema_version: 1,
				run: {
					namespace: t,
					app_id: n,
					driver_pod: r,
					driver_uid: i
				}
			}, null, 2) + "\n", `${n}.json`);
		},
		children: [/* @__PURE__ */ v.jsx(A, { name: "download" }), "Download receipt"]
	});
}
function ht({ app: e, config: t, run: n }) {
	let [i, a] = r.useState("");
	return /* @__PURE__ */ v.jsxs("div", {
		className: "run-actions",
		children: [
			/* @__PURE__ */ v.jsxs("a", {
				className: "button button-secondary",
				href: s(t, e),
				children: [/* @__PURE__ */ v.jsx(A, { name: "logs" }), " Driver logs"]
			}),
			/* @__PURE__ */ v.jsxs("button", {
				className: "button button-secondary",
				onClick: async function() {
					let e = new URL(c(t, n), window.location.origin).href;
					try {
						await navigator.clipboard.writeText(e), a("Run link copied.");
					} catch {
						a("Copy unavailable. Bookmark this page or download the receipt.");
					}
				},
				children: [/* @__PURE__ */ v.jsx(A, { name: "copy" }), " Copy run link"]
			}),
			/* @__PURE__ */ v.jsx(mt, { run: n }),
			/* @__PURE__ */ v.jsx("span", {
				className: "muted",
				role: "status",
				children: i
			})
		]
	});
}
function gt({ config: e, run: t, transport: n }) {
	let { snapshot: i, error: o, loading: s, refresh: c } = (
	// src/RunView.tsx
	function(e, t, n) {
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
	})(e.basePath, t, e.refreshInterval), l = i?.app, u = l && ["Succeeded", "Failed"].includes(l.status);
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
					/* @__PURE__ */ v.jsx("h1", { children: l?.name || t.app_id }),
					/* @__PURE__ */ v.jsxs("p", {
						className: "page-description",
						children: ["Run identity · ", /* @__PURE__ */ v.jsx("span", {
							className: "mono",
							children: t.driver_uid
						})]
					})
				] }), /* @__PURE__ */ v.jsxs("button", {
					className: "button button-secondary refresh-button",
					disabled: s,
					onClick: c,
					children: [/* @__PURE__ */ v.jsx(A, {
						name: "refresh",
						className: s ? "spinning" : ""
					}), " Refresh"]
				})]
			}),
			o ? /* @__PURE__ */ v.jsx("div", {
				role: "alert",
				className: "notice notice-error",
				children: o
			}) : l ? /* @__PURE__ */ v.jsxs("div", {
				className: "run-card",
				children: [
					/* @__PURE__ */ v.jsxs("div", {
						className: "run-state",
						children: [/* @__PURE__ */ v.jsx(Se, { status: l.status }), /* @__PURE__ */ v.jsxs("span", {
							className: "muted",
							children: [
								/* @__PURE__ */ v.jsx(ee, {
									label: "Driver",
									fetchedAt: i.at
								}),
								" ",
								u ? "Live refresh ended." : e.refreshInterval > 0 ? `Updates every ${e.refreshInterval}s.` : "Auto-refresh is off."
							]
						})]
					}),
					/* @__PURE__ */ v.jsx(ht, {
						app: l,
						config: e,
						run: t
					}),
					/* @__PURE__ */ v.jsx(Ee, { selected: l }),
					/* @__PURE__ */ v.jsx(pt, {
						config: e,
						app: l
					}),
					/* @__PURE__ */ v.jsx(ge, {
						app: l,
						transport: n
					}, l.status)
				]
			}) : /* @__PURE__ */ v.jsx("p", {
				role: "status",
				children: "Verifying driver…"
			}),
			/* @__PURE__ */ v.jsxs("a", {
				className: "text-link",
				href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(t.namespace)}`),
				children: [
					/* @__PURE__ */ v.jsx(A, { name: "back" }),
					" All applications in ",
					t.namespace
				]
			})
		]
	});
}
var _t = "spark-on-k8s/v1", vt = "SparkJob", yt = {
	cpu: "1",
	memory: "1024",
	memory_overhead: "512"
}, bt = [
	"IfNotPresent",
	"Always",
	"Never"
];
function L(e, t = "Use a SparkJob JSON template with supported fields.") {
	if (!e) throw Error(t);
}
function xt(e, t) {
	let n = 0, r;
	try {
		r = JSON.parse(e, (e, t) => (t && typeof t == "object" && !Array.isArray(t) && (n += Object.keys(t).length), t));
	} catch {
		throw Error(`${t} must be valid JSON.`);
	}
	for (let t of e.matchAll(/"(?:[^"\\]|\\.)*"(\s*:)?/g)) t[1] && n--;
	return L(n === 0, `${t} must have unique keys.`), r;
}
function R(e, t) {
	return L(e && typeof e == "object" && !Array.isArray(e)), t && L(Object.keys(e).every((e) => t.includes(e)), "Unsupported template fields. Use the remote CLI for jobs with advanced allocation settings."), e;
}
function St(e, t) {
	return e === void 0 && t !== void 0 ? t : (L(typeof e == "string" && e.trim() && !/[\r\n]/.test(e)), e);
}
function Ct(e, t = 0) {
	return L(typeof e == "number" && Number.isSafeInteger(e) && e >= t, `Enter a whole number of at least ${t} for each resource or count.`), String(e);
}
function wt(e = {}) {
	let t = R(e, Object.keys(yt));
	return {
		cpu: t.cpu === void 0 ? yt.cpu : Ct(t.cpu, 1),
		memory: t.memory === void 0 ? yt.memory : Ct(t.memory, 1),
		memory_overhead: t.memory_overhead === void 0 ? yt.memory_overhead : Ct(t.memory_overhead)
	};
}
var Tt = [
	"spark.sql.shuffle.partitions",
	"spark.default.parallelism",
	"spark.sql.adaptive.enabled",
	"spark.sql.adaptive.coalescePartitions.enabled",
	"spark.sql.autoBroadcastJoinThreshold",
	"spark.sql.broadcastTimeout",
	"spark.sql.session.timeZone"
];
function Et(e) {
	let t = e.app_arguments === void 0 ? [] : e.app_arguments;
	L(Array.isArray(t) && t.every((e) => typeof e == "string"), "Arguments must be a JSON list of strings, such as [\"--date\", \"2026-04-15\"].");
	let n = R(e.spark_conf === void 0 ? {} : e.spark_conf);
	L(Object.entries(n).every(([e, t]) => Tt.includes(e) && (typeof t == "string" || typeof t == "boolean" || Number.isSafeInteger(t))), "Use supported Spark tuning keys with string, integer or boolean values.");
	let r = R(e.driver_labels === void 0 ? {} : e.driver_labels);
	return L(Object.values(r).every((e) => typeof e == "string"), "Label values must be strings."), {
		...t.length && { app_arguments: t },
		...Object.keys(n).length && { spark_conf: n },
		...Object.keys(r).length && { driver_labels: r }
	};
}
function z(e, t) {
	let n = R(xt(e, "Template"), [
		"apiVersion",
		"kind",
		"metadata",
		"spec"
	]);
	L(n.apiVersion === _t && n.kind === vt);
	let r = St(R(n.metadata, ["name"]).name), i = R(n.spec, [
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
	]), a = St(i.namespace, "default");
	L((!t.namespaces || t.namespaces.includes(a)) && (t.namespaceEditable !== !1 || a === t.namespace), "This template uses a namespace outside the current console scope.");
	let o = St(i.service_account, "spark");
	L([
		r,
		a,
		o
	].every((e) => e.length <= 63), "Job name, namespace and service account must each be at most 63 characters.");
	let s = St(i.image_pull_policy, bt[0]);
	L(bt.includes(s));
	let c = R(i.executor_instances === void 0 ? {} : i.executor_instances, [
		"initial",
		"min",
		"max"
	]), l = c.max !== void 0 || c.min !== void 0, u = c.min === void 0 ? "0" : Ct(c.min);
	L(!l || c.max !== void 0, "Dynamic allocation requires a maximum executor count.");
	let d = Et(i);
	return {
		name: r,
		namespace: a,
		image: St(i.image),
		app_path: St(i.app_path),
		service_account: o,
		class_name: St(i.class_name, ""),
		image_pull_policy: s,
		max_runtime: i.max_runtime === void 0 ? "" : Ct(i.max_runtime, 1),
		driver_resources: wt(i.driver_resources),
		executor_resources: wt(i.executor_resources),
		dynamic: l,
		min: u,
		max: l ? Ct(c.max) : "4",
		initial: c.initial === void 0 ? l ? u : "2" : Ct(c.initial),
		app_arguments: JSON.stringify(d.app_arguments) ?? "",
		spark_conf: JSON.stringify(d.spark_conf) ?? "",
		driver_labels: JSON.stringify(d.driver_labels) ?? ""
	};
}
function en(e) {
	return {
		cpu: +e.cpu,
		memory: +e.memory,
		memory_overhead: +e.memory_overhead
	};
}
function tn(e) {
	let { name: t, namespace: n, image: r, app_path: i, service_account: a, class_name: o, image_pull_policy: s, max_runtime: c, initial: l, dynamic: u, min: d, max: f, app_arguments: p, spark_conf: m, driver_labels: h } = e;
	L(!u || +d <= +l && +l <= +f, "Initial executors must fall between the minimum and maximum.");
	let g = {
		namespace: n,
		service_account: a,
		image: r,
		app_path: i,
		image_pull_policy: s,
		...o && { class_name: o },
		...c && { max_runtime: +c },
		driver_resources: en(e.driver_resources),
		executor_resources: en(e.executor_resources),
		executor_instances: {
			initial: +l,
			...u && {
				min: +d,
				max: +f
			}
		},
		...Et({
			app_arguments: xt(p || "[]", "Arguments"),
			spark_conf: xt(m || "{}", "Spark configuration"),
			driver_labels: xt(h || "{}", "Driver labels")
		})
	}, _ = {
		apiVersion: _t,
		kind: vt,
		metadata: { name: t },
		spec: g
	}, v = JSON.stringify(_, null, 2) + "\n";
	return L(new Blob([v]).size <= 1048576, "The job exceeds the 1 MiB request limit."), {
		json: v,
		job: _
	};
}
function nn(e) {
	let t = (e) => JSON.stringify(e).replace(/[\u007f-\u009f\u2028\u2029\ufffe\uffff]/g, (e) => "\\u" + e.charCodeAt(0).toString(16).padStart(4, "0"));
	return [
		`apiVersion: ${_t}`,
		`kind: ${vt}`,
		"metadata:",
		`  name: ${t(e.metadata.name)}`,
		"spec:",
		...Object.entries(e.spec).map(([e, n]) => `  ${e}: ${t(n)}`),
		""
	].join("\n");
}
var rn = class extends Error {};
async function an(e, t, n, r) {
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
	if ((i.status === 403 && o.error?.code === "policy_denied" || i.status === 422 && o.error?.code === "invalid_job") && typeof o.error.message == "string" && o.error.message) throw new rn(o.error.message);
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
var on = "button button-secondary", sn = "button submit-primary", cn = {
	type: "number",
	required: !0,
	min: 0,
	max: 2 ** 53 - 1
}, ln = {
	required: !0,
	maxLength: 63,
	pattern: "[a-z0-9]([a-z0-9\\-]*[a-z0-9])?",
	title: "Use lowercase letters, digits and internal hyphens."
};
function un({ draft: e }) {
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
			/* @__PURE__ */ v.jsxs("h2", { children: [/* @__PURE__ */ v.jsx(A, { name: "layers" }), "Estimated peak"] }),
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
function dn({ config: e }) {
	let [t, n] = r.useState(() => function(e) {
		return {
			name: "",
			namespace: e,
			service_account: "spark",
			image: "",
			app_path: "",
			image_pull_policy: bt[0],
			class_name: "",
			max_runtime: "",
			driver_resources: yt,
			executor_resources: yt,
			dynamic: !1,
			initial: "2",
			min: "0",
			max: "4",
			app_arguments: "",
			driver_labels: "",
			spark_conf: ""
		};
	}(e.namespace)), [i, o] = r.useState(""), [s, l] = r.useState(!1), u = r.useRef(!1), [f, p] = r.useState(), [m, h] = r.useState(), [g, _] = r.useState(null), y = r.useRef(null), b = r.useRef(null), x = r.useRef(null), S = e.namespaceEditable === !1 ? [e.namespace] : e.namespaces;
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
		if (u.current || r === "submit" && !f || (r === "json" || r === "yaml") && !b.current?.reportValidity()) return;
		u.current = !0, l(!0), o(""), _(null);
		let i = !1, a = !1;
		try {
			if (r instanceof File) {
				if (r.size > 1048576) throw Error("Choose a JSON template up to 1 MiB.");
				n(z(await r.text(), e));
				return;
			}
			let o = f?.request ?? tn(t);
			if (r === "json" || r === "yaml") {
				j(r === "json" ? o.json : nn(o.job), `${t.name}.${r}`);
				return;
			}
			i = !0;
			let s = await an(e, o, r, _);
			"resources" in s ? p({
				request: o,
				preview: s
			}) : (a = !0, h(s));
		} catch (e) {
			if (p(void 0), r === "submit" && !(e instanceof rn)) a = !0, h("unknown");
			else {
				let t = i && !(e instanceof rn);
				o(t ? "Could not verify the plan. Check your gateway connection and access." : d(e)), requestAnimationFrame(() => x.current?.focus());
			}
		} finally {
			l(!1), u.current = a;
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
							className: sn,
							href: c(e, {
								...m,
								driver_uid: m.driver_uid
							}),
							children: ["View this run ", /* @__PURE__ */ v.jsx(A, { name: "arrow" })]
						}),
						/* @__PURE__ */ v.jsxs("a", {
							className: !n && m.driver_uid ? on : sn,
							href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(t.namespace)}`),
							children: ["View applications ", /* @__PURE__ */ v.jsx(A, { name: "arrow" })]
						}),
						!n && m.driver_uid && /* @__PURE__ */ v.jsx(mt, { run: {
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
					className: on,
					disabled: s,
					onClick: () => y.current?.click(),
					children: [/* @__PURE__ */ v.jsx(A, { name: "logs" }), "Import JSON template"]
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
				disabled: s || !!f,
				className: "submit-fields",
				children: [
					/* @__PURE__ */ v.jsxs("section", {
						className: "submit-card",
						children: [/* @__PURE__ */ v.jsxs("h2", { children: [/* @__PURE__ */ v.jsx(A, { name: "grid" }), "Application"] }), /* @__PURE__ */ v.jsxs("div", {
							className: "submit-grid",
							children: [
								/* @__PURE__ */ v.jsxs("label", {
									className: "submit-span",
									children: ["Job name", /* @__PURE__ */ v.jsx("input", {
										...w("name"),
										...ln,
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
									...ln
								})] }),
								/* @__PURE__ */ v.jsxs("label", { children: ["Service account", /* @__PURE__ */ v.jsx("input", {
									...w("service_account"),
									...ln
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
									children: bt.map((e) => /* @__PURE__ */ v.jsx("option", { children: e }, e))
								})] })
							]
						})]
					}),
					/* @__PURE__ */ v.jsxs("section", {
						className: "submit-card",
						children: [
							/* @__PURE__ */ v.jsxs("h2", { children: [/* @__PURE__ */ v.jsx(A, { name: "layers" }), "Resources"] }),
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
											...cn,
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
										...cn,
										...w("initial")
									})] }),
									t.dynamic && /* @__PURE__ */ v.jsxs(v.Fragment, { children: [/* @__PURE__ */ v.jsxs("label", { children: ["Minimum executors", /* @__PURE__ */ v.jsx("input", {
										...cn,
										...w("min")
									})] }), /* @__PURE__ */ v.jsxs("label", { children: ["Maximum executors", /* @__PURE__ */ v.jsx("input", {
										...cn,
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
							/* @__PURE__ */ v.jsxs("h2", { children: [/* @__PURE__ */ v.jsx(A, { name: "terminal" }), "Arguments and settings"] }),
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
				children: [/* @__PURE__ */ v.jsx(un, { draft: t }), /* @__PURE__ */ v.jsxs("section", {
					className: "submit-card",
					children: [
						/* @__PURE__ */ v.jsxs("button", {
							type: "submit",
							className: sn,
							disabled: s || !!f,
							children: [
								s && !f ? "Working…" : "Plan job",
								" ",
								/* @__PURE__ */ v.jsx(A, { name: "arrow" })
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
								className: on,
								disabled: s,
								onClick: () => T("json"),
								children: [/* @__PURE__ */ v.jsx(A, { name: "download" }), "JSON template"]
							}), /* @__PURE__ */ v.jsxs("button", {
								type: "button",
								className: on,
								disabled: s,
								onClick: () => T("yaml"),
								children: [/* @__PURE__ */ v.jsx(A, { name: "download" }), "YAML"]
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
				u.current || p(void 0);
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
						className: on,
						disabled: s,
						onClick: () => p(void 0),
						children: "Back to edit"
					}), /* @__PURE__ */ v.jsxs("button", {
						className: sn,
						disabled: s,
						onClick: () => T("submit"),
						children: [/* @__PURE__ */ v.jsx(A, { name: "play" }), s ? "Submitting…" : "Submit job"]
					})]
				})
			]
		})
	] });
}
// src/ConnectServers.tsx
var fn = "/webserver/api/connect", pn = [
	"Running",
	"Pending",
	"Failed",
	"Succeeded",
	"Deleting",
	"Unknown"
];
function mn(e) {
	return e.status === "deleting" ? "Deleting" : e.driver_phase || "Unknown";
}
function hn(e, t) {
	return e.status === "terminated" || e.status === "deleting" || e.max_runtime == null || e.remaining_seconds == null ? 1e400 : t + e.remaining_seconds * 1e3;
}
function gn(e, t) {
	let n = Math.max(e.observed, t);
	return Math.max(0, Math.ceil((e.deadline - n) / 1e3));
}
function _n(e) {
	if (e < 60) return `${e}s`;
	if (e < 3600) return `${Math.floor(e / 60)}m`;
	let t = Math.floor(e / 3600);
	return t >= 24 ? `${Math.floor(t / 24)}d ${t % 24}h` : `${t}h ${Math.floor(e / 60) % 60}m`;
}
function vn({ server: e, now: t }) {
	let { max_runtime: n, status: r } = e;
	if (n == null) return /* @__PURE__ */ v.jsx("span", {
		className: "muted",
		children: "No runtime limit"
	});
	if (r === "terminated" || r === "deleting") return /* @__PURE__ */ v.jsxs("span", { children: [_n(n), " limit"] });
	if (!Number.isFinite(e.deadline)) return /* @__PURE__ */ v.jsxs("span", { children: [_n(n), " limit · Deadline unknown"] });
	let i = gn(e, t);
	return /* @__PURE__ */ v.jsxs("div", {
		className: i <= 900 ? "connect-warning" : "",
		children: [
			/* @__PURE__ */ v.jsx("strong", { children: i ? `${_n(i)} left` : "Deadline reached" }),
			" ·",
			" ",
			_n(n),
			" limit",
			/* @__PURE__ */ v.jsx("progress", {
				"aria-label": "Runtime used",
				max: n,
				value: n - i
			})
		]
	});
}
function yn({ config: e, onNamespaceChange: t }) {
	let { namespace: n } = e, [i, o] = r.useState(n), [s, c] = r.useState([]), [l, u] = r.useState(""), [f, m] = r.useState("all"), [h, g] = r.useState(!1), [_, y] = r.useState("default"), [b, x] = r.useState(null), [S, C] = r.useState(!1), [w, T] = r.useState(null), [E, D] = r.useState(!0), [O, ee] = r.useState(""), [k, te] = r.useState(""), [ne, j] = r.useState(Date.now), re = r.useRef(null), ie = r.useCallback(async (t) => {
		re.current?.abort();
		let r = new AbortController();
		re.current = r, D(!0), ee(""), t || (x(null), c([]));
		try {
			let i = new URLSearchParams({ namespace: n });
			t && i.set("continue_from", t);
			let o = await (await p(await fetch(a(e.basePath, fn + "?" + i), {
				signal: AbortSignal.any([r.signal, AbortSignal.timeout(3e4)]),
				credentials: "same-origin"
			}))).json();
			if (r.signal.aborted) return;
			if (!Array.isArray(o?.items) || o.items.some((e) => e?.namespace !== n || typeof e.app_id != "string" || typeof e.driver_uid != "string" || !e.driver_uid)) throw Error("Invalid server list for this namespace.");
			let s = Date.now(), l = o.items.map((e) => ({
				...e,
				observed: s,
				deadline: hn(e, s)
			}));
			c((e) => t ? [...e, ...l] : l), x(o.next_cursor), C(o.allow_delete === !0 && e.allowDelete), j(s);
		} catch (e) {
			r.signal.aborted || ee(d(e));
		} finally {
			r.signal.aborted || D(!1);
		}
	}, [
		e.basePath,
		n,
		e.allowDelete
	]);
	r.useEffect(() => {
		ie();
		let e = window.setInterval(() => j(Date.now()), 1e4);
		return () => {
			re.current?.abort(), window.clearInterval(e);
		};
	}, [ie]);
	let ae = r.useMemo(() => _ === "deadline" ? [...s].sort((e, t) => e.deadline - t.deadline) : s, [s, _]), M = l.trim().toLowerCase(), oe = ae.filter((e) => gn(e, ne) <= 900), se = (h ? oe : ae).filter((e) => (f === "all" || mn(e) === f) && (!M || e.app_id.toLowerCase().includes(M) || e.name?.toLowerCase().includes(M))), ce = !!M || f !== "all" || h;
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
					te(""), ie();
				},
				children: [/* @__PURE__ */ v.jsx(A, {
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
					children: [/* @__PURE__ */ v.jsx(A, { name: "layers" }), " Namespace"]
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
					/* @__PURE__ */ v.jsx(A, { name: "clock" }),
					" 15 min left or less · ",
					oe.length,
					" loaded"
				]
			})]
		}),
		k && /* @__PURE__ */ v.jsx("p", {
			role: "status",
			className: "notice notice-info",
			children: k
		}),
		O && /* @__PURE__ */ v.jsx("p", {
			role: "alert",
			className: "notice notice-error",
			children: O
		}),
		!O && !s.length && !b && !E && /* @__PURE__ */ v.jsxs("div", {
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
								ce && `${se.length} of `,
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
									/* @__PURE__ */ v.jsx(A, { name: "search" }),
									/* @__PURE__ */ v.jsx("span", {
										className: "sr-only",
										children: "Search loaded Connect servers"
									}),
									/* @__PURE__ */ v.jsx("input", {
										type: "search",
										placeholder: "Name or application ID…",
										value: l,
										onChange: (e) => u(e.target.value)
									})
								]
							}),
							/* @__PURE__ */ v.jsxs("label", {
								className: "status-select",
								children: [/* @__PURE__ */ v.jsx("span", {
									className: "sr-only",
									children: "Filter by driver status"
								}), /* @__PURE__ */ v.jsxs("select", {
									value: f,
									onChange: (e) => m(e.target.value),
									children: [/* @__PURE__ */ v.jsx("option", {
										value: "all",
										children: "All statuses"
									}), pn.map((e) => /* @__PURE__ */ v.jsx("option", { children: e }, e))]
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
				!se.length && /* @__PURE__ */ v.jsxs("div", {
					className: "empty-state",
					children: [
						/* @__PURE__ */ v.jsx("h3", { children: "No matching servers on loaded pages" }),
						b && /* @__PURE__ */ v.jsx("p", { children: "Load more to search additional servers." }),
						/* @__PURE__ */ v.jsx("button", {
							className: "button button-secondary",
							onClick: () => {
								u(""), m("all"), g(!1);
							},
							children: "Clear filters"
						})
					]
				}),
				se.map((e) => {
					let t = Math.max(0, Math.floor((ne - e.observed) / 1e3));
					return /* @__PURE__ */ v.jsxs("article", {
						className: "connect-row",
						children: [
							/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("h2", { children: e.name || e.app_id }), /* @__PURE__ */ v.jsx("span", {
								className: "mono",
								children: e.app_id
							})] }),
							/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx(Se, { status: mn(e) }), /* @__PURE__ */ v.jsxs("span", {
								className: "muted",
								children: [e.spark_version && `Spark ${e.spark_version} · `, e.age_seconds == null ? "Age unknown" : `Age ${_n(e.age_seconds + t)}`]
							})] }),
							/* @__PURE__ */ v.jsx(vn, {
								server: e,
								now: ne
							}),
							/* @__PURE__ */ v.jsxs("button", {
								className: "button button-secondary button-small",
								disabled: E,
								onClick: () => T(e),
								"aria-label": `Inspect ${e.app_id}`,
								children: ["Inspect ", /* @__PURE__ */ v.jsx(A, { name: "arrow" })]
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
			onClick: () => void ie(b),
			children: "Load more"
		}),
		w && /* @__PURE__ */ v.jsx(xn, {
			server: w,
			config: e,
			allowDelete: S,
			close: () => T(null),
			onDeleted: (e) => {
				T(null), te(e), ie();
			}
		})
	] });
}
async function bn(e, t) {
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
function xn({ server: e, config: t, allowDelete: n, close: i, onDeleted: o }) {
	let [s, u] = r.useState(""), [f, m] = r.useState(null), h = r.useRef(null);
	r.useEffect(() => () => h.current?.abort(), []);
	let [g, _] = r.useState(!1), [y, b] = r.useState(""), [x, S] = r.useState(!1), [C, w] = r.useState(""), { namespace: T, app_id: E } = e, D = f?.observation, O = n && D && !D.missing.includes("driver"), k = D && !D.missing.length && (D.status === "running" || D.status === "starting"), te = fn + "/" + encodeURIComponent(T) + "/" + encodeURIComponent(E);
	async function j(n, r, i) {
		let o = AbortSignal.timeout(3e4);
		return (await p(await fetch(a(t.basePath, te + (r ? "" : "/status")), {
			method: r ? "DELETE" : "POST",
			credentials: "same-origin",
			redirect: "error",
			signal: i ? AbortSignal.any([i, o]) : o,
			headers: {
				"Content-Type": "application/json",
				...l(e.driver_uid),
				...r ? { "X-Spark-Confirm-Delete": E } : {}
			},
			body: n
		}))).json();
	}
	async function re(t) {
		if (g || !t && !s) return;
		let n = new AbortController();
		h.current = n, b(""), _(!0), S(!1), w(""), m(null), t && u("");
		try {
			let r = t ? await bn(t, e) : s;
			if (n.signal.aborted) return;
			u(r);
			let i = await j(r, !1, n.signal);
			if (n.signal.aborted) return;
			if (!Array.isArray(i?.missing) || ![
				"running",
				"starting",
				"deleting",
				"terminated",
				"unknown",
				"missing"
			].includes(i.status) || i.status === "missing" != !!i.missing.length || typeof i.endpoint != "string" || i.driver_reason != null && typeof i.driver_reason != "string" || i.missing.some((e) => ![
				"driver",
				"driver_service",
				"connect_service"
			].includes(e)) || i.activity != null && ![i.activity.active_sessions, i.activity.active_operations].every((e) => Number.isSafeInteger(e) && e >= 0)) throw Error("Invalid server status. Verify the receipt again.");
			m({
				fetchedAt: /* @__PURE__ */ new Date(),
				observation: i
			});
		} catch (e) {
			n.signal.aborted || b(d(e));
		} finally {
			h.current = null, n.signal.aborted || _(!1);
		}
	}
	async function ie() {
		if (O && s && x && C === E && !g) {
			_(!0);
			try {
				let e = await j(s, !0);
				if (e.status === "absent") o(`${E} is already absent.`);
				else if (e.status === "deletion_requested") o(`Deletion requested for ${E}. Kubernetes cleanup can take time.`);
				else throw Error("Unexpected response.");
			} catch (e) {
				b(`${d(e)} Deletion could be incomplete. Verify the receipt again before retrying.`), m(null), S(!1), w("");
			} finally {
				_(!1);
			}
		}
	}
	return /* @__PURE__ */ v.jsxs(ne, {
		title: x ? "Delete Connect server?" : e.name || E,
		onClose: () => {
			g && x || i();
		},
		className: "connect-dialog",
		children: [
			/* @__PURE__ */ v.jsxs("dl", {
				className: "detail-grid",
				children: [
					/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Application ID" }), /* @__PURE__ */ v.jsx("dd", {
						className: "mono",
						children: E
					})] }),
					/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Namespace" }), /* @__PURE__ */ v.jsx("dd", { children: T })] }),
					/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Driver" }), /* @__PURE__ */ v.jsx("dd", { children: e.driver_pod })] }),
					/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Driver UID" }), /* @__PURE__ */ v.jsx("dd", {
						className: "mono",
						children: e.driver_uid
					})] }),
					!x && /* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Image" }), /* @__PURE__ */ v.jsx("dd", { children: e.image || "Unknown" })] })
				]
			}),
			y && /* @__PURE__ */ v.jsx("p", {
				role: "alert",
				className: "notice notice-error",
				children: y
			}),
			!x && /* @__PURE__ */ v.jsxs("label", {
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
						disabled: g,
						onChange: (e) => {
							let t = e.target.files?.[0];
							e.target.value = "", t && re(t);
						}
					})
				]
			}),
			g && /* @__PURE__ */ v.jsx("p", {
				role: "status",
				children: x ? "Requesting deletion…" : "Verifying receipt…"
			}),
			s && /* @__PURE__ */ v.jsxs("div", {
				className: "connect-verification",
				children: [
					/* @__PURE__ */ v.jsxs("button", {
						className: "button button-secondary button-small",
						disabled: g,
						onClick: () => void re(),
						children: [/* @__PURE__ */ v.jsx(A, { name: "refresh" }), " Recheck receipt"]
					}),
					f && /* @__PURE__ */ v.jsx("span", {
						className: "muted",
						children: /* @__PURE__ */ v.jsx(ee, {
							label: "Status",
							fetchedAt: f.fetchedAt
						})
					}),
					!x && k && /* @__PURE__ */ v.jsxs("a", {
						className: "text-link",
						href: c(t, e),
						children: ["View this run ", /* @__PURE__ */ v.jsx(A, { name: "arrow" })]
					})
				]
			}),
			D && /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
				D.missing.length ? /* @__PURE__ */ v.jsxs("p", {
					className: "notice notice-warning",
					role: "status",
					children: ["Missing resources · ", D.missing.join(", ")]
				}) : /* @__PURE__ */ v.jsxs("p", {
					className: "notice notice-success",
					role: "status",
					children: ["Resource identities verified · ", D.status]
				}),
				/* @__PURE__ */ v.jsxs("dl", {
					className: "detail-grid",
					children: [
						/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Active sessions" }), /* @__PURE__ */ v.jsx("dd", { children: D.activity?.active_sessions ?? "Unknown" })] }),
						/* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Active operations" }), /* @__PURE__ */ v.jsx("dd", { children: D.activity?.active_operations ?? "Unknown" })] }),
						D.driver_reason && /* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: "Driver reason" }), /* @__PURE__ */ v.jsx("dd", { children: D.driver_reason })] })
					]
				}),
				!x && D.missing.length === 0 && /* @__PURE__ */ v.jsxs("p", {
					className: "connect-endpoint",
					children: [
						"Private endpoint ",
						/* @__PURE__ */ v.jsx("code", { children: D.endpoint }),
						" · Query readiness unchecked"
					]
				}),
				O && (x ? /* @__PURE__ */ v.jsxs(v.Fragment, { children: [/* @__PURE__ */ v.jsxs("label", {
					className: "connect-input",
					children: [
						"Type ",
						E,
						" to confirm",
						/* @__PURE__ */ v.jsx("span", {
							className: "muted",
							children: "This stops the driver and removes its Services. Activity can change. Connected clients will lose their sessions."
						}),
						/* @__PURE__ */ v.jsx("input", {
							autoComplete: "off",
							spellCheck: !1,
							value: C,
							onChange: (e) => w(e.target.value),
							disabled: g
						})
					]
				}), /* @__PURE__ */ v.jsxs("div", {
					className: "dialog-actions",
					children: [/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						disabled: g,
						onClick: () => {
							S(!1), w("");
						},
						children: "Cancel"
					}), /* @__PURE__ */ v.jsx("button", {
						className: "button button-danger",
						disabled: g || C !== E,
						onClick: () => void ie(),
						children: "Confirm deletion"
					})]
				})] }) : /* @__PURE__ */ v.jsx("div", {
					className: "dialog-actions destructive-actions",
					children: /* @__PURE__ */ v.jsx("button", {
						className: "button button-danger-outline",
						onClick: () => S(!0),
						children: "Delete server"
					})
				}))
			] })
		]
	});
}
// node_modules/scheduler/cjs/scheduler.production.js
var Sn = /* @__PURE__ */ e(((e) => {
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
			if (n(c) !== null) m = !0, S || (S = !0, O());
			else {
				var t = n(l);
				t !== null && A(x, t.startTime - e);
			}
		}
	}
	var S = !1, C = -1, w = 5, T = -1;
	function E() {
		return g ? !0 : !(e.unstable_now() - T < w);
	}
	function D() {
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
								u !== null && A(x, u.startTime - t), i = !1;
							}
						}
						break e;
					} finally {
						d = null, f = a, p = !1;
					}
					i = void 0;
				}
			} finally {
				i ? O() : S = !1;
			}
		}
	}
	var O;
	if (typeof y == "function") O = function() {
		y(D);
	};
	else if (typeof MessageChannel < "u") {
		var ee = new MessageChannel(), k = ee.port2;
		ee.port1.onmessage = D, O = function() {
			k.postMessage(null);
		};
	} else O = function() {
		_(D, 0);
	};
	function A(t, n) {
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
		}, a > o ? (r.sortIndex = a, t(l, r), n(c) === null && r === n(l) && (h ? (v(C), C = -1) : h = !0, A(x, a - o))) : (r.sortIndex = s, t(c, r), m || p || (m = !0, S || (S = !0, O()))), r;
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
})), 
// node_modules/scheduler/index.js
Cn = /* @__PURE__ */ e(((e, t) => {
	t.exports = Sn();
})), 
// node_modules/react-dom/cjs/react-dom.production.js
wn = /* @__PURE__ */ e(((e) => {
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
})), 
// node_modules/react-dom/index.js
Tn = /* @__PURE__ */ e(((e, t) => {
	function n() {
		if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ < "u" && typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE == "function") try {
			__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(n);
		} catch (e) {
			console.error(e);
		}
	}
	n(), t.exports = wn();
})), 
// node_modules/react-dom/cjs/react-dom-client.production.js
En = /* @__PURE__ */ e(((e) => {
	var t = Cn(), r = n(), i = Tn();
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
		var t = e.tag;
		if (t === 5 || t === 26 || t === 27 || t === 6) return e;
		for (e = e.child; e !== null;) {
			if ((t = u(e)) !== null) return t;
			e = e.sibling;
		}
		return null;
	}
	function d(e, t, n, r, i, a) {
		for (; e !== null;) {
			if ((e.tag === 5 || e.tag === 27 || e.tag === 6) && n(e, r, i, a) || (e.tag !== 22 || e.memoizedState === null) && (t || e.tag !== 5 && e.tag !== 27) && d(e.child, t, n, r, i, a)) return !0;
			e = e.sibling;
		}
		return !1;
	}
	function f(e) {
		for (e = e.return; e !== null;) {
			if (e.tag === 3 || e.tag === 5 || e.tag === 27) return e;
			e = e.return;
		}
		return null;
	}
	function p(e) {
		var t = !1;
		for (e = e.return; e !== null && (e.tag === 4 && (t = !0), e.tag !== 3 && e.tag !== 5 && e.tag !== 27);) e = e.return;
		return t;
	}
	function m(e) {
		var t = [null, null], n = f(e);
		return n === null || h(t, e, n.child, { foundSelf: !1 }), t;
	}
	function h(e, t, n, r) {
		for (; n !== null;) {
			if (n === t) r.foundSelf = !0;
			else if (n.tag === 5 || n.tag === 27 || n.tag === 6) {
				if (r.foundSelf) return e[1] = n, !0;
				e[0] = n;
			} else if ((n.tag !== 22 || n.memoizedState === null) && h(e, t, n.child, r)) return !0;
			n = n.sibling;
		}
		return !1;
	}
	function g(e) {
		switch (e.tag) {
			case 5:
			case 27:
			case 6: return e.stateNode;
			case 3: return e.stateNode.containerInfo;
			default: throw Error(a(559));
		}
	}
	var _ = null, v = null;
	function y(e, t, n) {
		return e === n || e === t && (_ = e, !0);
	}
	function b(e, t, n) {
		return e === n ? (v = e, !1) : e === t && (v !== null && (_ = e), !0);
	}
	function x(e) {
		if (e === null) return null;
		do
			e = e === null ? null : e.return;
		while (e && e.tag !== 5 && e.tag !== 27 && e.tag !== 3);
		return e || null;
	}
	function S(e, t, n) {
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
	var C = Object.assign, w = Symbol.for("react.element"), T = Symbol.for("react.transitional.element"), E = Symbol.for("react.portal"), D = Symbol.for("react.fragment"), O = Symbol.for("react.strict_mode"), ee = Symbol.for("react.profiler"), k = Symbol.for("react.consumer"), A = Symbol.for("react.context"), te = Symbol.for("react.forward_ref"), ne = Symbol.for("react.suspense"), j = Symbol.for("react.suspense_list"), re = Symbol.for("react.memo"), ie = Symbol.for("react.lazy"), ae = Symbol.for("react.activity"), M = Symbol.for("react.legacy_hidden"), oe = Symbol.for("react.memo_cache_sentinel"), se = Symbol.for("react.view_transition"), ce = Symbol.for("react.recoverable"), le = Symbol.iterator;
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
			case ee: return "Profiler";
			case O: return "StrictMode";
			case ne: return "Suspense";
			case j: return "SuspenseList";
			case ae: return "Activity";
			case se: return "ViewTransition";
		}
		if (typeof e == "object") switch (e.$$typeof) {
			case E: return "Portal";
			case A: return e.displayName || "Context";
			case k: return (e._context.displayName || "Context") + ".Consumer";
			case te:
				var t = e.render;
				return e = e.displayName, e ||= (e = t.displayName || t.name || "") === "" ? "ForwardRef" : "ForwardRef(" + e + ")";
			case re: return (t = e.displayName || null) === null ? fe(e.type) || "Memo" : t;
			case ie:
				t = e._payload, e = e._init;
				try {
					return fe(e(t));
				} catch {}
		}
		return null;
	}
	var pe = Array.isArray, N = r.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE, P = i.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE, me = {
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
	function F(e, t) {
		ge++, he[ge] = e.current, e.current = t;
	}
	var ye = _e(null), be = _e(null), xe = _e(null), Se = _e(null);
	function Ce(e, t) {
		switch (F(xe, t), F(be, e), F(ye, null), t.nodeType) {
			case 9:
			case 11:
				e = (e = t.documentElement) && (e = e.namespaceURI) ? g6(e) : 0;
				break;
			default: if (e = t.tagName, t = t.namespaceURI) t = g6(t), e = _6(t, e);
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
		ve(ye), F(ye, e);
	}
	function we() {
		ve(ye), ve(be), ve(xe);
	}
	function Te(e) {
		var t = e.memoizedState;
		t !== null && (Cx._currentValue = t.memoizedState, F(Se, e)), t = ye.current;
		var n = _6(t, e.type);
		t !== n && (F(be, e), F(ye, n));
	}
	function Ee(e) {
		be.current === e && (ve(ye), ve(be)), Se.current === e && (ve(Se), Cx._currentValue = me);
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
	function ot(e) {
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
	var st = Object.prototype.hasOwnProperty, ct = t.unstable_scheduleCallback, lt = t.unstable_cancelCallback, I = t.unstable_shouldYield, ut = t.unstable_requestPaint, dt = t.unstable_now, ft = t.unstable_getCurrentPriorityLevel, pt = t.unstable_ImmediatePriority, mt = t.unstable_UserBlockingPriority, ht = t.unstable_NormalPriority, gt = t.unstable_LowPriority, _t = t.unstable_IdlePriority, vt = t.log, yt = t.unstable_setDisableYieldValue, bt = null, L = null;
	function xt(e) {
		if (typeof vt == "function" && yt(e), L && typeof L.setStrictMode == "function") try {
			L.setStrictMode(bt, e);
		} catch {}
	}
	var R = Math.clz32 ? Math.clz32 : function(e) {
		return (e >>>= 0) == 0 ? 32 : 31 - (St(e) / Ct | 0) | 0;
	}, St = Math.log, Ct = Math.LN2, wt = 256, Tt = 262144, Et = 4194304;
	function z(e) {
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
	function en(e, t, n) {
		var r = e.pendingLanes;
		if (r === 0) return 0;
		var i = 0, a = e.suspendedLanes, o = e.pingedLanes;
		e = e.warmLanes;
		var s = r & 0x7ffffff;
		return s === 0 ? (s = r & ~a) === 0 ? o === 0 ? n || (n = r & ~e) !== 0 && (i = z(n)) : i = z(o) : i = z(s) : (r = s & ~a) === 0 ? (o &= s) === 0 ? n || (n = s & ~e) !== 0 && (i = z(n)) : i = z(o) : i = z(r), i === 0 ? 0 : t !== 0 && t !== i && (t & a) === 0 && (a = i & -i, n = t & -t, a >= n || a === 32 && n & 4194048) ? t : i;
	}
	function tn(e, t) {
		return (e.pendingLanes & ~(e.suspendedLanes & ~e.pingedLanes) & t) === 0;
	}
	function nn(e, t) {
		t & 8 && (t |= t & 32);
		var n = e.entangledLanes;
		if (n !== 0) for (e = e.entanglements, n &= t; 0 < n;) {
			var r = 31 - R(n), i = 1 << r;
			t |= e[r], n &= ~i;
		}
		return t;
	}
	function rn(e, t) {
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
	function an() {
		var e = Et;
		return !((Et <<= 1) & 62914560) && (Et = 4194304), e;
	}
	function on(e) {
		for (var t = [], n = 0; 31 > n; n++) t.push(e);
		return t;
	}
	function sn(e, t) {
		e.pendingLanes |= t, t !== 268435456 && (e.suspendedLanes = 0, e.pingedLanes = 0, e.warmLanes = 0);
	}
	function cn(e, t, n) {
		e.pendingLanes |= t, e.suspendedLanes &= ~t;
		var r = 31 - R(t);
		e.entangledLanes |= t, e.entanglements[r] = e.entanglements[r] | 0x40000000 | n & 261930;
	}
	function ln(e, t) {
		var n = e.entangledLanes |= t;
		for (e = e.entanglements; n;) {
			var r = 31 - R(n), i = 1 << r;
			i & t | e[r] & t && (e[r] |= t), n &= ~i;
		}
	}
	function un(e, t) {
		var n = t & -t;
		return ((n = n & 42 ? 1 : dn(n)) & (e.suspendedLanes | t)) === 0 ? n : 0;
	}
	function dn(e) {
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
	function fn(e) {
		return e &= -e, 2 < e ? 8 < e ? e & 0x7ffffff ? 32 : 268435456 : 8 : 2;
	}
	function pn() {
		var e = P.p;
		return e === 0 ? (e = window.event) === void 0 ? 32 : u5(e.type) : e;
	}
	function mn(e, t) {
		var n = P.p;
		try {
			return P.p = e, t();
		} finally {
			P.p = n;
		}
	}
	var hn = Math.random().toString(36).slice(2), gn = "__reactFiber$" + hn, _n = "__reactProps$" + hn, vn = "__reactContainer$" + hn, yn = "__reactEvents$" + hn, bn = "__reactListeners$" + hn, xn = "__reactHandles$" + hn, Sn = "__reactResources$" + hn, wn = "__reactMarker$" + hn, En = "__reactLoad$" + hn;
	function er(e) {
		delete e[gn], delete e[_n], delete e[bn], delete e[xn];
	}
	function tr(e) {
		var t;
		if (t = e[gn]) return t;
		for (var n = e.parentNode; n;) {
			if (t = n[vn] || n[gn]) {
				if (n = t.alternate, t.child !== null || n !== null && n.child !== null) for (e = m8(e); e !== null;) {
					if (n = e[gn]) return n;
					e = m8(e);
				}
				return t;
			}
			e = n, n = e.parentNode;
		}
		return null;
	}
	function nr(e) {
		if (e = e[gn] || e[vn]) {
			var t = e.tag;
			if (t === 5 || t === 6 || t === 13 || t === 31 || t === 26 || t === 27 || t === 3) return e;
		}
		return null;
	}
	function rr(e) {
		var t = e.tag;
		if (t === 5 || t === 26 || t === 27 || t === 6) return e.stateNode;
		throw Error(a(33));
	}
	function ir(e) {
		var t = e[Sn];
		return t ||= e[Sn] = {
			hoistableStyles: /* @__PURE__ */ new Map(),
			hoistableScripts: /* @__PURE__ */ new Map()
		};
	}
	function B(e) {
		e[wn] = !0;
	}
	function ar(e) {
		e[En] = void 0;
	}
	var or = /* @__PURE__ */ new Set(), sr = {};
	function cr(e, t) {
		lr(e, t), lr(e + "Capture", t);
	}
	function lr(e, t) {
		for (sr[e] = t, e = 0; e < t.length; e++) or.add(t[e]);
	}
	var ur = RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"), dr = {}, fr = {}, V = !1;
	function pr() {
		var e = V;
		return V = !1, e;
	}
	function mr(e, t, n) {
		if (st.call(fr, t) || !st.call(dr, t) && (ur.test(t) ? fr[t] = !0 : (dr[t] = !0, 0))) {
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
	function hr(e, t, n) {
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
	function gr(e, t, n, r) {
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
	function _r(e) {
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
	function vr(e) {
		var t = e.type;
		return (e = e.nodeName) && e.toLowerCase() === "input" && (t === "checkbox" || t === "radio");
	}
	function yr(e) {
		if (!e._valueTracker) {
			var t = vr(e) ? "checked" : "value";
			e._valueTracker = function(e, t, n) {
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
			}(e, t, "" + e[t]);
		}
	}
	function br(e) {
		if (!e) return !1;
		var t = e._valueTracker;
		if (!t) return !0;
		var n = t.getValue(), r = "";
		return e && (r = vr(e) ? e.checked ? "true" : "false" : e.value), (e = r) !== n && (t.setValue(e), !0);
	}
	var xr = /[\n"\\]/g;
	function Sr(e) {
		return e.replace(xr, function(e) {
			return "\\" + e.charCodeAt(0).toString(16) + " ";
		});
	}
	function Cr(e, t, n, r, i, a, o, s) {
		e.name = "", o != null && typeof o != "function" && typeof o != "symbol" && typeof o != "boolean" ? e.type = o : e.removeAttribute("type"), t == null ? o !== "submit" && o !== "reset" || e.removeAttribute("value") : o === "number" ? (t === 0 && e.value === "" || e.value != t) && (e.value = "" + _r(t)) : e.value !== "" + _r(t) && (e.value = "" + _r(t)), t == null ? n == null ? r != null && e.removeAttribute("value") : Tr(e, _r(n)) : o === "number" && e.value == t ? Tr(e, _r(e.value)) : Tr(e, _r(t)), i == null && a != null && (e.defaultChecked = !!a), i != null && (e.checked = i && typeof i != "function" && typeof i != "symbol"), s != null && typeof s != "function" && typeof s != "symbol" && typeof s != "boolean" ? e.name = "" + _r(s) : e.removeAttribute("name");
	}
	function wr(e, t, n, r, i, a, o, s) {
		if (a != null && typeof a != "function" && typeof a != "symbol" && typeof a != "boolean" && (e.type = a), t != null || n != null) {
			if (!(a !== "submit" && a !== "reset" || t != null)) {
				yr(e);
				return;
			}
			n = n == null ? "" : "" + _r(n), t = t == null ? n : "" + _r(t), s || t === e.value || (e.value = t), e.defaultValue = t;
		}
		r ??= i, r = typeof r != "function" && typeof r != "symbol" && !!r, e.checked = s ? e.checked : !!r, e.defaultChecked = !!r, o != null && typeof o != "function" && typeof o != "symbol" && typeof o != "boolean" && (e.name = o), yr(e);
	}
	function Tr(e, t) {
		e.defaultValue !== "" + t && (e.defaultValue = "" + t);
	}
	function Er(e, t, n, r) {
		if (e = e.options, t) {
			t = {};
			for (var i = 0; i < n.length; i++) t["$" + n[i]] = !0;
			for (n = 0; n < e.length; n++) i = t.hasOwnProperty("$" + e[n].value), e[n].selected !== i && (e[n].selected = i), i && r && (e[n].defaultSelected = !0);
		} else {
			for (n = "" + _r(n), t = null, i = 0; i < e.length; i++) {
				if (e[i].value === n) {
					e[i].selected = !0, r && (e[i].defaultSelected = !0);
					return;
				}
				t !== null || e[i].disabled || (t = e[i]);
			}
			t !== null && (t.selected = !0);
		}
	}
	function ei(e, t, n) {
		t != null && ((t = "" + _r(t)) !== e.value && (e.value = t), n == null) ? e.defaultValue !== t && (e.defaultValue = t) : e.defaultValue = n == null ? "" : "" + _r(n);
	}
	function ti(e, t, n, r) {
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
		n = _r(t), e.defaultValue = n, (r = e.textContent) === n && r !== "" && r !== null && (e.value = r), yr(e);
	}
	function ni(e, t) {
		if (t) {
			var n = e.firstChild;
			if (n && n === e.lastChild && n.nodeType === 3) {
				n.nodeValue = t;
				return;
			}
		}
		e.textContent = t;
	}
	var ri = new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));
	function ii(e, t, n) {
		var r = t.indexOf("--") === 0;
		n == null || typeof n == "boolean" || n === "" ? r ? e.setProperty(t, "") : t === "float" ? e.cssFloat = "" : e[t] = "" : r ? e.setProperty(t, n) : typeof n != "number" || n === 0 || ri.has(t) ? t === "float" ? e.cssFloat = n : e[t] = ("" + n).trim() : e[t] = n + "px";
	}
	function ai(e, t, n) {
		if (t != null && typeof t != "object") throw Error(a(62));
		if (e = e.style, n != null) {
			for (var r in n) !n.hasOwnProperty(r) || t != null && t.hasOwnProperty(r) || (r.indexOf("--") === 0 ? e.setProperty(r, "") : r === "float" ? e.cssFloat = "" : e[r] = "", V = !0);
			for (var i in t) r = t[i], t.hasOwnProperty(i) && n[i] !== r && (ii(e, i, r), V = !0);
		} else for (var o in t) t.hasOwnProperty(o) && ii(e, o, t[o]);
	}
	function oi(e) {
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
	var si = /* @__PURE__ */ new Map([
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
	]), ci = /^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;
	function li(e) {
		return ci.test("" + e) ? "javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')" : e;
	}
	function ui() {}
	var di = null;
	function fi(e) {
		return (e = e.target || e.srcElement || window).correspondingUseElement && (e = e.correspondingUseElement), e.nodeType === 3 ? e.parentNode : e;
	}
	var pi = null, mi = null;
	function hi(e) {
		var t = nr(e);
		if (t && (e = t.stateNode)) {
			var n = e[_n] || null;
			switch (e = t.stateNode, t.type) {
				case "input":
					if (Cr(e, n.value, n.defaultValue, n.defaultValue, n.checked, n.defaultChecked, n.type, n.name), t = n.name, n.type === "radio" && t != null) {
						for (n = e; n.parentNode;) n = n.parentNode;
						for (n = n.querySelectorAll("input[name=\"" + Sr("" + t) + "\"][type=\"radio\"]"), t = 0; t < n.length; t++) {
							var r = n[t];
							if (r !== e && r.form === e.form) {
								var i = r[_n] || null;
								if (!i) throw Error(a(90));
								Cr(r, i.value, i.defaultValue, i.defaultValue, i.checked, i.defaultChecked, i.type, i.name);
							}
						}
						for (t = 0; t < n.length; t++) (r = n[t]).form === e.form && br(r);
					}
					break;
				case "textarea":
					ei(e, n.value, n.defaultValue);
					break;
				case "select": (t = n.value) != null && Er(e, !!n.multiple, t, !1);
			}
		}
	}
	var gi = !1;
	function _i(e, t, n) {
		if (gi) return e(t, n);
		gi = !0;
		try {
			return e(t);
		} finally {
			if (gi = !1, (pi !== null || mi !== null) && (T2(), pi && (t = pi, e = mi, mi = pi = null, hi(t), e))) for (t = 0; t < e.length; t++) hi(e[t]);
		}
	}
	function vi(e, t) {
		var n = e.stateNode;
		if (n === null) return null;
		var r = n[_n] || null;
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
	var yi = typeof window < "u" && window.document !== void 0 && window.document.createElement !== void 0, bi = !1;
	if (yi) try {
		var xi = {};
		Object.defineProperty(xi, "passive", { get: function() {
			bi = !0;
		} }), window.addEventListener("test", xi, xi), window.removeEventListener("test", xi, xi);
	} catch {
		bi = !1;
	}
	var Si = null, Ci = null, wi = null;
	function Ti() {
		if (wi) return wi;
		var e, t = Ci, n = t.length, r, i = "value" in Si ? Si.value : Si.textContent, a = i.length;
		for (e = 0; e < n && t[e] === i[e]; e++);
		var o = n - e;
		for (r = 1; r <= o && t[n - r] === i[a - r]; r++);
		return wi = i.slice(e, 1 < r ? 1 - r : void 0);
	}
	function Ei(e) {
		var t = e.keyCode;
		return "charCode" in e ? (e = e.charCode) === 0 && t === 13 && (e = 13) : e = t, e === 10 && (e = 13), 32 <= e || e === 13 ? e : 0;
	}
	function ea() {
		return !0;
	}
	function ta() {
		return !1;
	}
	function na(e) {
		function t(t, n, r, i, a) {
			for (var o in this._reactName = t, this._targetInst = r, this.type = n, this.nativeEvent = i, this.target = a, this.currentTarget = null, e) e.hasOwnProperty(o) && (t = e[o], this[o] = t ? t(i) : i[o]);
			return this.isDefaultPrevented = (i.defaultPrevented == null ? !1 === i.returnValue : i.defaultPrevented) ? ea : ta, this.isPropagationStopped = ta, this;
		}
		return C(t.prototype, {
			preventDefault: function() {
				this.defaultPrevented = !0;
				var e = this.nativeEvent;
				e && (e.preventDefault ? e.preventDefault() : typeof e.returnValue != "unknown" && (e.returnValue = !1), this.isDefaultPrevented = ea);
			},
			stopPropagation: function() {
				var e = this.nativeEvent;
				e && (e.stopPropagation ? e.stopPropagation() : typeof e.cancelBubble != "unknown" && (e.cancelBubble = !0), this.isPropagationStopped = ea);
			},
			persist: function() {},
			isPersistent: ea
		}), t;
	}
	var ra = {
		eventPhase: 0,
		bubbles: 0,
		cancelable: 0,
		timeStamp: function(e) {
			return e.timeStamp || Date.now();
		},
		defaultPrevented: 0,
		isTrusted: 0
	}, ia = na(ra), aa = C({}, ra, {
		view: 0,
		detail: 0
	}), oa = na(aa), sa, ca, la, ua = C({}, aa, {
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
		getModifierState: xa,
		button: 0,
		buttons: 0,
		relatedTarget: function(e) {
			return e.relatedTarget === void 0 ? e.fromElement === e.srcElement ? e.toElement : e.fromElement : e.relatedTarget;
		},
		movementX: function(e) {
			return "movementX" in e ? e.movementX : (e !== la && (la && e.type === "mousemove" ? (sa = e.screenX - la.screenX, ca = e.screenY - la.screenY) : ca = sa = 0, la = e), sa);
		},
		movementY: function(e) {
			return "movementY" in e ? e.movementY : ca;
		}
	}), da = na(ua), fa = na(C({}, ua, { dataTransfer: 0 })), pa = na(C({}, aa, { relatedTarget: 0 })), ma = na(C({}, ra, {
		animationName: 0,
		elapsedTime: 0,
		pseudoElement: 0
	})), ha = na(C({}, ra, { clipboardData: function(e) {
		return "clipboardData" in e ? e.clipboardData : window.clipboardData;
	} })), ga = na(C({}, ra, { data: 0 })), _a = {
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
	}, va = {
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
	}, ya = {
		Alt: "altKey",
		Control: "ctrlKey",
		Meta: "metaKey",
		Shift: "shiftKey"
	};
	function ba(e) {
		var t = this.nativeEvent;
		return t.getModifierState ? t.getModifierState(e) : (e = ya[e]) ? !!t[e] : !1;
	}
	function xa() {
		return ba;
	}
	var Sa = na(C({}, aa, {
		key: function(e) {
			if (e.key) {
				var t = _a[e.key] || e.key;
				if (t !== "Unidentified") return t;
			}
			return e.type === "keypress" ? (e = Ei(e)) === 13 ? "Enter" : String.fromCharCode(e) : e.type === "keydown" || e.type === "keyup" ? va[e.keyCode] || "Unidentified" : "";
		},
		code: 0,
		location: 0,
		ctrlKey: 0,
		shiftKey: 0,
		altKey: 0,
		metaKey: 0,
		repeat: 0,
		locale: 0,
		getModifierState: xa,
		charCode: function(e) {
			return e.type === "keypress" ? Ei(e) : 0;
		},
		keyCode: function(e) {
			return e.type === "keydown" || e.type === "keyup" ? e.keyCode : 0;
		},
		which: function(e) {
			return e.type === "keypress" ? Ei(e) : e.type === "keydown" || e.type === "keyup" ? e.keyCode : 0;
		}
	})), Ca = na(C({}, ua, {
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
	})), wa = na(C({}, ra, { submitter: 0 })), Ta = na(C({}, aa, {
		touches: 0,
		targetTouches: 0,
		changedTouches: 0,
		altKey: 0,
		metaKey: 0,
		ctrlKey: 0,
		shiftKey: 0,
		getModifierState: xa
	})), Ea = na(C({}, ra, {
		propertyName: 0,
		elapsedTime: 0,
		pseudoElement: 0
	})), eo = na(C({}, ua, {
		deltaX: function(e) {
			return "deltaX" in e ? e.deltaX : "wheelDeltaX" in e ? -e.wheelDeltaX : 0;
		},
		deltaY: function(e) {
			return "deltaY" in e ? e.deltaY : "wheelDeltaY" in e ? -e.wheelDeltaY : "wheelDelta" in e ? -e.wheelDelta : 0;
		},
		deltaZ: 0,
		deltaMode: 0
	})), to = na(C({}, ra, {
		newState: 0,
		oldState: 0,
		source: 0
	})), no = [
		9,
		13,
		27,
		32
	], ro = yi && "CompositionEvent" in window, io = null;
	yi && "documentMode" in document && (io = document.documentMode);
	var ao = yi && "TextEvent" in window && !io, oo = yi && (!ro || io && 8 < io && 11 >= io), so = " ", co = !1;
	function lo(e, t) {
		switch (e) {
			case "keyup": return no.indexOf(t.keyCode) !== -1;
			case "keydown": return t.keyCode !== 229;
			case "keypress":
			case "mousedown":
			case "focusout": return !0;
			default: return !1;
		}
	}
	function uo(e) {
		return typeof (e = e.detail) == "object" && "data" in e ? e.data : null;
	}
	var fo = !1, po = {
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
	function mo(e) {
		var t = e && e.nodeName && e.nodeName.toLowerCase();
		return t === "input" ? !!po[e.type] : t === "textarea";
	}
	function ho(e, t, n, r) {
		pi ? mi ? mi.push(r) : mi = [r] : pi = r, t = t6(t, "onChange"), 0 < t.length && (n = new ia("onChange", "change", null, n, r), e.push({
			event: n,
			listeners: t
		}));
	}
	var go = null, _o = null;
	function vo(e) {
		x3(e, 0);
	}
	function yo(e) {
		if (br(rr(e))) return e;
	}
	function bo(e, t) {
		if (e === "change") return t;
	}
	var xo = !1;
	if (yi) {
		var So;
		if (yi) {
			var Co = "oninput" in document;
			if (!Co) {
				var wo = document.createElement("div");
				wo.setAttribute("oninput", "return;"), Co = typeof wo.oninput == "function";
			}
			So = Co;
		} else So = !1;
		xo = So && (!document.documentMode || 9 < document.documentMode);
	}
	function To() {
		go && (go.detachEvent("onpropertychange", Eo), _o = go = null);
	}
	function Eo(e) {
		if (e.propertyName === "value" && yo(_o)) {
			var t = [];
			ho(t, _o, e, fi(e)), _i(vo, t);
		}
	}
	function es(e, t, n) {
		e === "focusin" ? (To(), go = t, _o = n, go.attachEvent("onpropertychange", Eo)) : e === "focusout" && To();
	}
	function ts(e) {
		if (e === "selectionchange" || e === "keyup" || e === "keydown") return yo(_o);
	}
	function ns(e, t) {
		if (e === "click") return yo(t);
	}
	function rs(e, t) {
		if (e === "input" || e === "change") return yo(t);
	}
	var is = typeof Object.is == "function" ? Object.is : function(e, t) {
		return e === t && (e !== 0 || 1 / e == 1 / t) || e !== e && t !== t;
	};
	function as(e, t) {
		if (is(e, t)) return !0;
		if (typeof e != "object" || !e || typeof t != "object" || !t) return !1;
		var n = Object.keys(e), r = Object.keys(t);
		if (n.length !== r.length) return !1;
		for (r = 0; r < n.length; r++) {
			var i = n[r];
			if (!st.call(t, i) || !is(e[i], t[i])) return !1;
		}
		return !0;
	}
	function os(e) {
		if ((e ||= typeof document < "u" ? document : void 0) === void 0) return null;
		try {
			return e.activeElement || e.body;
		} catch {
			return e.body;
		}
	}
	function ss(e) {
		for (; e && e.firstChild;) e = e.firstChild;
		return e;
	}
	function cs(e, t) {
		var n = ss(e);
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
			n = ss(n);
		}
	}
	function ls(e, t) {
		return e && t ? e === t ? !0 : e && e.nodeType === 3 ? !1 : t && t.nodeType === 3 ? ls(e, t.parentNode) : "contains" in e ? e.contains(t) : e.compareDocumentPosition ? !!(e.compareDocumentPosition(t) & 16) : !1 : !1;
	}
	function us(e) {
		e = e != null && e.ownerDocument != null && e.ownerDocument.defaultView != null ? e.ownerDocument.defaultView : window;
		for (var t = os(e.document); t instanceof e.HTMLIFrameElement;) {
			try {
				var n = typeof t.contentWindow.location.href == "string";
			} catch {
				n = !1;
			}
			if (n) e = t.contentWindow;
			else break;
			t = os(e.document);
		}
		return t;
	}
	function ds(e) {
		var t = e && e.nodeName && e.nodeName.toLowerCase();
		return t && (t === "input" && (e.type === "text" || e.type === "search" || e.type === "tel" || e.type === "url" || e.type === "password") || t === "textarea" || e.contentEditable === "true");
	}
	var fs = yi && "documentMode" in document && 11 >= document.documentMode, ps = null, ms = null, hs = null, gs = !1;
	function _s(e, t, n) {
		var r = n.window === n ? n.document : n.nodeType === 9 ? n : n.ownerDocument;
		gs || ps == null || ps !== os(r) || (r = ps, "selectionStart" in r && ds(r) ? r = {
			start: r.selectionStart,
			end: r.selectionEnd
		} : (r = (r.ownerDocument && r.ownerDocument.defaultView || window).getSelection(), r = {
			anchorNode: r.anchorNode,
			anchorOffset: r.anchorOffset,
			focusNode: r.focusNode,
			focusOffset: r.focusOffset
		}), hs && as(hs, r) || (hs = r, r = t6(ms, "onSelect"), 0 < r.length && (t = new ia("onSelect", "select", null, t, n), e.push({
			event: t,
			listeners: r
		}), t.target = ps)));
	}
	function vs(e, t) {
		var n = {};
		return n[e.toLowerCase()] = t.toLowerCase(), n["Webkit" + e] = "webkit" + t, n["Moz" + e] = "moz" + t, n;
	}
	var ys = {
		animationend: vs("Animation", "AnimationEnd"),
		animationiteration: vs("Animation", "AnimationIteration"),
		animationstart: vs("Animation", "AnimationStart"),
		transitionrun: vs("Transition", "TransitionRun"),
		transitionstart: vs("Transition", "TransitionStart"),
		transitioncancel: vs("Transition", "TransitionCancel"),
		transitionend: vs("Transition", "TransitionEnd")
	}, bs = {}, xs = {};
	yi && (xs = document.createElement("div").style, "AnimationEvent" in window || (delete ys.animationend.animation, delete ys.animationiteration.animation, delete ys.animationstart.animation), "TransitionEvent" in window || delete ys.transitionend.transition);
	function Ss(e) {
		if (bs[e]) return bs[e];
		if (!ys[e]) return e;
		var t = ys[e], n;
		for (n in t) if (t.hasOwnProperty(n) && n in xs) return bs[e] = t[n];
		return e;
	}
	var Cs = Ss("animationend"), ws = Ss("animationiteration"), Ts = Ss("animationstart"), Es = Ss("transitionrun"), ec = Ss("transitionstart"), tc = Ss("transitioncancel"), nc = Ss("transitionend"), rc = /* @__PURE__ */ new Map(), ic = "abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error fullscreenChange fullscreenError gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");
	ic.push("scrollEnd");
	function ac(e, t) {
		rc.set(e, t), cr(t, [e]);
	}
	var oc = 0;
	function sc(e, t) {
		if (e.name != null && e.name !== "auto") return e.name;
		if (t.autoName !== null) return t.autoName;
		e = o2.identifierPrefix;
		var n = oc++;
		return e = "_" + e + "t_" + n.toString(32) + "_", t.autoName = e;
	}
	function cc(e) {
		if (e == null || typeof e == "string") return e;
		var t = null, n = m2;
		if (n !== null) for (var r = 0; r < n.length; r++) {
			var i = e[n[r]];
			if (i != null) {
				if (i === "none") return "none";
				t = t == null ? i : t + (" " + i);
			}
		}
		return t ?? e.default;
	}
	function lc(e, t) {
		return e = cc(e), (t = cc(t)) == null ? e === "auto" ? null : e : t === "auto" ? null : t;
	}
	var uc = typeof reportError == "function" ? reportError : function(e) {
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
	}, dc = [], fc = 0, pc = 0;
	function mc() {
		for (var e = fc, t = pc = fc = 0; t < e;) {
			var n = dc[t];
			dc[t++] = null;
			var r = dc[t];
			dc[t++] = null;
			var i = dc[t];
			dc[t++] = null;
			var a = dc[t];
			if (dc[t++] = null, r !== null && i !== null) {
				var o = r.pending;
				o === null ? i.next = i : (i.next = o.next, o.next = i), r.pending = i;
			}
			a !== 0 && vc(n, i, a);
		}
	}
	function hc(e, t, n, r) {
		dc[fc++] = e, dc[fc++] = t, dc[fc++] = n, dc[fc++] = r, pc |= r, e.lanes |= r, (e = e.alternate) !== null && (e.lanes |= r);
	}
	function gc(e, t, n, r) {
		return hc(e, t, n, r), yc(e);
	}
	function _c(e, t) {
		return hc(e, null, null, t), yc(e);
	}
	function vc(e, t, n) {
		e.lanes |= n;
		var r = e.alternate;
		r !== null && (r.lanes |= n);
		for (var i = !1, a = e.return; a !== null;) a.childLanes |= n, (r = a.alternate) !== null && (r.childLanes |= n), a.tag === 22 && ((e = a.stateNode) === null || e._visibility & 1 || (i = !0)), e = a, a = a.return;
		return e.tag === 3 ? (a = e.stateNode, i && t !== null && (i = 31 - R(n), e = a.hiddenUpdates, (r = e[i]) === null ? e[i] = [t] : r.push(t), t.lane = n | 536870912), a) : null;
	}
	function yc(e) {
		if (50 < h2) throw h2 = 0, g2 = null, Error(a(185));
		for (var t = e.return; t !== null;) e = t, t = e.return;
		return e.tag === 3 ? e.stateNode : null;
	}
	var bc = {};
	function xc(e, t, n, r) {
		this.tag = e, this.key = n, this.sibling = this.child = this.return = this.stateNode = this.type = this.elementType = null, this.index = 0, this.refCleanup = this.ref = null, this.pendingProps = t, this.dependencies = this.memoizedState = this.updateQueue = this.memoizedProps = null, this.mode = r, this.subtreeFlags = this.flags = 0, this.deletions = null, this.childLanes = this.lanes = 0, this.alternate = null;
	}
	function Sc(e, t, n, r) {
		return new xc(e, t, n, r);
	}
	function Cc(e) {
		return !(!(e = e.prototype) || !e.isReactComponent);
	}
	function wc(e, t) {
		var n = e.alternate;
		return n === null ? (n = Sc(e.tag, t, e.key, e.mode), n.elementType = e.elementType, n.type = e.type, n.stateNode = e.stateNode, n.alternate = e, e.alternate = n) : (n.pendingProps = t, n.type = e.type, n.flags = 0, n.subtreeFlags = 0, n.deletions = null), n.flags = e.flags & 0x47f00000, n.childLanes = e.childLanes, n.lanes = e.lanes, n.child = e.child, n.memoizedProps = e.memoizedProps, n.memoizedState = e.memoizedState, n.updateQueue = e.updateQueue, t = e.dependencies, n.dependencies = t === null ? null : {
			lanes: t.lanes,
			firstContext: t.firstContext
		}, n.sibling = e.sibling, n.index = e.index, n.ref = e.ref, n.refCleanup = e.refCleanup, n;
	}
	function Tc(e, t) {
		e.flags &= 0x47f00002;
		var n = e.alternate;
		return n === null ? (e.childLanes = 0, e.lanes = t, e.child = null, e.subtreeFlags = 0, e.memoizedProps = null, e.memoizedState = null, e.updateQueue = null, e.dependencies = null, e.stateNode = null) : (e.childLanes = n.childLanes, e.lanes = n.lanes, e.child = n.child, e.subtreeFlags = 0, e.deletions = null, e.memoizedProps = n.memoizedProps, e.memoizedState = n.memoizedState, e.updateQueue = n.updateQueue, e.type = n.type, t = n.dependencies, e.dependencies = t === null ? null : {
			lanes: t.lanes,
			firstContext: t.firstContext
		}), e;
	}
	function Ec(e, t, n, r, i, o) {
		var s = 0;
		if (typeof (r = e) == "function") Cc(r) && (s = 1);
		else if (typeof r == "string") s = function(e, t, n) {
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
		}(e, n, ye.current) ? 26 : e === "html" || e === "head" || e === "body" ? 27 : 5;
		else e: switch (r) {
			case ae: return e = Sc(31, n, t, i), e.elementType = ae, e.lanes = o, e;
			case D: return el(n.children, i, o, t);
			case O:
				s = 8, i |= 24;
				break;
			case ee: return e = Sc(12, n, t, i | 2), e.elementType = ee, e.lanes = o, e;
			case ne: return e = Sc(13, n, t, i), e.elementType = ne, e.lanes = o, e;
			case j: return e = Sc(19, n, t, i), e.elementType = j, e.lanes = o, e;
			case M:
			case se: return e = i | 32, e = Sc(30, n, t, e), e.elementType = se, e.lanes = o, e.stateNode = {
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
					case te:
						s = 11;
						break e;
					case re:
						s = 14;
						break e;
					case ie:
						s = 16, r = null;
						break e;
				}
				s = 29, n = Error(a(130, e === null ? "null" : typeof e, "")), r = null;
		}
		return t = Sc(s, n, t, i), t.elementType = e, t.type = r, t.lanes = o, t;
	}
	function el(e, t, n, r) {
		return e = Sc(7, e, r, t), e.lanes = n, e;
	}
	function tl(e, t, n) {
		return e = Sc(6, e, null, t), e.lanes = n, e;
	}
	function nl(e) {
		var t = Sc(18, null, null, 0);
		return t.stateNode = e, t;
	}
	function rl(e, t, n) {
		return t = Sc(4, e.children === null ? [] : e.children, e.key, t), t.lanes = n, t.stateNode = {
			containerInfo: e.containerInfo,
			pendingChildren: null,
			implementation: e.implementation
		}, t;
	}
	var il = /* @__PURE__ */ new WeakMap();
	function al(e, t) {
		if (typeof e == "object" && e) {
			var n = il.get(e);
			return n === void 0 ? (t = {
				value: e,
				source: t,
				stack: ot(t)
			}, il.set(e, t), t) : n;
		}
		return {
			value: e,
			source: t,
			stack: ot(t)
		};
	}
	var ol = [], sl = 0, cl = null, ll = 0, ul = [], dl = 0, fl = null, pl = 1, ml = "";
	function hl(e, t) {
		ol[sl++] = ll, ol[sl++] = cl, cl = e, ll = t;
	}
	function gl(e, t, n) {
		ul[dl++] = pl, ul[dl++] = ml, ul[dl++] = fl, fl = e;
		var r = pl;
		e = ml;
		var i = 32 - R(r) - 1;
		r &= ~(1 << i), n += 1;
		var a = 32 - R(t) + i;
		if (30 < a) {
			var o = i - i % 5;
			a = (r & (1 << o) - 1).toString(32), r >>= o, i -= o, pl = 1 << 32 - R(t) + i | n << i | r, ml = a + e;
		} else pl = 1 << a | n << i | r, ml = e;
	}
	function _l(e) {
		e.return !== null && (hl(e, 1), gl(e, 1, 0));
	}
	function vl(e) {
		for (; e === cl;) cl = ol[--sl], ol[sl] = null, ll = ol[--sl], ol[sl] = null;
		for (; e === fl;) fl = ul[--dl], ul[dl] = null, ml = ul[--dl], ul[dl] = null, pl = ul[--dl], ul[dl] = null;
	}
	function yl(e, t) {
		ul[dl++] = pl, ul[dl++] = ml, ul[dl++] = fl, pl = t.id, ml = t.overflow, fl = e;
	}
	var bl = null, xl = null, H = !1, Sl = null, Cl = !1, wl = Error(a(519));
	function Tl(e) {
		throw iu(al(Error(a(418, 1 < arguments.length && arguments[1] !== void 0 && arguments[1] ? "text" : "HTML", "")), e)), wl;
	}
	function El(e) {
		var t = e.stateNode, n = e.type, r = e.memoizedProps;
		switch (t[gn] = e, t[_n] = r, n) {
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
				for (n = 0; n < y3.length; n++) Q(y3[n], t);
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
				Q("invalid", t), wr(t, r.value, r.defaultValue, r.checked, r.defaultChecked, r.type, r.name, !0);
				break;
			case "select":
				Q("invalid", t);
				break;
			case "textarea": Q("invalid", t), ti(t, r.value, r.defaultValue, r.children);
		}
		typeof (n = r.children) != "string" && typeof n != "number" && typeof n != "bigint" || t.textContent === "" + n || !0 === r.suppressHydrationWarning || s6(t.textContent, n) ? (r.popover != null && (Q("beforetoggle", t), Q("toggle", t)), r.onScroll != null && Q("scroll", t), r.onScrollEnd != null && Q("scrollend", t), r.onClick != null && (t.onclick = ui), t = !0) : t = !1, t || Tl(e, !0);
	}
	function eu(e) {
		for (bl = e.return; bl;) switch (bl.tag) {
			case 5:
			case 31:
			case 13:
				Cl = !1;
				return;
			case 27:
			case 3:
				Cl = !0;
				return;
			default: bl = bl.return;
		}
	}
	function tu(e) {
		if (e !== bl) return !1;
		if (!H) return eu(e), H = !0, !1;
		var t = e.tag, n;
		if ((n = t !== 3 && t !== 27) && ((n = t === 5) && (n = e.type, n = n === "form" || n === "button" || y6(e.type, e.memoizedProps)), n = !n), n && xl && Tl(e), eu(e), t === 13) {
			if (e = e.memoizedState, !(e = e === null ? null : e.dehydrated)) throw Error(a(317));
			xl = p8(e);
		} else if (t === 31) {
			if (e = e.memoizedState, !(e = e === null ? null : e.dehydrated)) throw Error(a(317));
			xl = p8(e);
		} else t === 27 ? (t = xl, eb(e.type) ? (e = f8, f8 = null, xl = e) : xl = t) : xl = bl ? d8(e.stateNode.nextSibling) : null;
		return !0;
	}
	function nu() {
		xl = bl = null, H = !1;
	}
	function ru() {
		var e = Sl;
		return e !== null && (Ty === null ? Ty = e : Ty.push.apply(Ty, e), Sl = null), e;
	}
	function iu(e) {
		Sl === null ? Sl = [e] : Sl.push(e);
	}
	var au = _e(null), ou = null, su = null;
	function cu(e, t, n) {
		F(au, t._currentValue), t._currentValue = n;
	}
	function lu(e) {
		e._currentValue = au.current, ve(au);
	}
	function uu(e, t, n) {
		for (; e !== null;) {
			var r = e.alternate;
			if ((e.childLanes & t) === t ? r !== null && (r.childLanes & t) !== t && (r.childLanes |= t) : (e.childLanes |= t, r !== null && (r.childLanes |= t)), e === n) break;
			e = e.return;
		}
	}
	function du(e, t, n, r) {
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
						o.lanes |= n, (c = o.alternate) !== null && (c.lanes |= n), uu(o.return, n, e), r || (s = null);
						break e;
					}
					o = c.next;
				}
			} else if (i.tag === 18) {
				if ((s = i.return) === null) throw Error(a(341));
				s.lanes |= n, (o = s.alternate) !== null && (o.lanes |= n), uu(s, n, e), s = null;
			} else i.tag === 13 && i.memoizedState !== null && i.memoizedState.dehydrated === null ? (i.lanes |= n, (s = i.alternate) !== null && (s.lanes |= n), uu(i.return, n, e), s = i.child, s = s === null ? null : s.sibling) : s = i.child;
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
	function fu(e, t, n, r) {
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
					is(i.pendingProps.value, s.value) || (e === null ? e = [c] : e.push(c));
				}
			} else if (i === Se.current) {
				if ((s = i.alternate) === null) throw Error(a(387));
				s.memoizedState.memoizedState !== i.memoizedState.memoizedState && (e === null ? e = [Cx] : e.push(Cx));
			}
			i = i.return;
		}
		return e !== null && du(t, e, n, r), t.flags |= 262144, e !== null;
	}
	function pu(e) {
		for (e = e.firstContext; e !== null;) {
			if (!is(e.context._currentValue, e.memoizedValue)) return !0;
			e = e.next;
		}
		return !1;
	}
	function mu(e) {
		ou = e, su = null, (e = e.dependencies) !== null && (e.firstContext = null);
	}
	function hu(e) {
		return _u(ou, e);
	}
	function gu(e, t) {
		return ou === null && mu(e), _u(e, t);
	}
	function _u(e, t) {
		var n = t._currentValue;
		if (t = {
			context: t,
			memoizedValue: n,
			next: null
		}, su === null) {
			if (e === null) throw Error(a(308));
			su = t, e.dependencies = {
				lanes: 0,
				firstContext: t
			}, e.flags |= 524288;
		} else su = su.next = t;
		return n;
	}
	var vu = typeof AbortController < "u" ? AbortController : function() {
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
	}, yu = t.unstable_scheduleCallback, bu = t.unstable_NormalPriority, xu = {
		$$typeof: A,
		Consumer: null,
		Provider: null,
		_currentValue: null,
		_currentValue2: null,
		_threadCount: 0
	};
	function Su() {
		return {
			controller: new vu(),
			data: /* @__PURE__ */ new Map(),
			refCount: 0
		};
	}
	function Cu(e) {
		e.refCount--, e.refCount === 0 && yu(bu, function() {
			e.controller.abort();
		});
	}
	function wu(e, t) {
		if (e.pendingLanes & 4194048) {
			var n = e.transitionTypes;
			for (n === null && (n = e.transitionTypes = []), e = 0; e < t.length; e++) {
				var r = t[e];
				n.indexOf(r) === -1 && n.push(r);
			}
		}
	}
	var Tu = null, Eu = null, ed = 0, td = 0, nd = null;
	function rd() {
		if (--ed === 0 && (Tu = null, Eu !== null)) {
			nd !== null && (nd.status = "fulfilled");
			var e = Eu;
			Eu = null, td = 0, nd = null;
			for (var t = 0; t < e.length; t++) (0, e[t])();
		}
	}
	function id(e, t) {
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
	var ad = N.S;
	N.S = function(e, t) {
		if (t2 = dt(), typeof t == "object" && t && typeof t.then == "function" && function(e, t) {
			if (Eu === null) {
				var n = Eu = [];
				ed = 0, td = h3(), nd = {
					status: "pending",
					value: void 0,
					then: function(e) {
						n.push(e);
					}
				};
			}
			return ed++, t.then(rd, rd), t;
		}(e, t), Tu !== null) for (var n = n3; n !== null;) wu(n, Tu), n = n.next;
		if ((n = e.types) !== null) {
			for (var r = n3; r !== null;) wu(r, n), r = r.next;
			if (td !== 0) {
				(r = Tu) === null && (r = Tu = []);
				for (var i = 0; i < n.length; i++) {
					var a = n[i];
					r.indexOf(a) === -1 && r.push(a);
				}
			}
		}
		ad !== null && ad(e, t);
	};
	var od = _e(null);
	function sd() {
		var e = od.current;
		return e === null ? q.pooledCache : e;
	}
	function cd(e, t) {
		t === null ? F(od, od.current) : F(od, t.pool);
	}
	function ld() {
		var e = sd();
		return e === null ? null : {
			parent: xu._currentValue,
			pool: e
		};
	}
	var ud = Error(a(460)), dd = Error(a(474)), fd = Error(a(542)), pd = { then: function() {} };
	function md(e) {
		return (e = e.status) === "fulfilled" || e === "rejected";
	}
	function hd(e, t, n) {
		switch ((n = e[n]) === void 0 ? e.push(t) : n !== t && (t.then(ui, ui), t = n), t.status) {
			case "fulfilled": return t.value;
			case "rejected": throw e = t.reason, yd(e), e === void 0 && !("reason" in t) ? Error(a(600)) : e;
			default:
				if (typeof t.status == "string") t.then(ui, ui);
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
					case "rejected": throw e = t.reason, yd(e), e;
				}
				throw _d = t, ud;
		}
	}
	function gd(e) {
		try {
			return (0, e._init)(e._payload);
		} catch (e) {
			throw typeof e == "object" && e && typeof e.then == "function" ? (_d = e, ud) : e;
		}
	}
	var _d = null;
	function vd() {
		if (_d === null) throw Error(a(459));
		var e = _d;
		return _d = null, e;
	}
	function yd(e) {
		if (e === ud || e === fd) throw Error(a(483));
	}
	var bd = null, xd = 0;
	function Sd(e) {
		var t = xd;
		return xd += 1, bd === null && (bd = []), hd(bd, e, t);
	}
	function Cd(e, t) {
		t = t.props.ref, e.ref = t === void 0 ? null : t;
	}
	function wd(e, t) {
		throw t.$$typeof === w ? Error(a(525)) : (e = Object.prototype.toString.call(t), Error(a(31, e === "[object Object]" ? "object with keys {" + Object.keys(t).join(", ") + "}" : e)));
	}
	function Td(e) {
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
			return e = wc(e, t), e.index = 0, e.sibling = null, e;
		}
		function o(t, n, r) {
			return t.index = r, e ? (r = t.alternate) === null ? (t.flags |= 0x8000002, n) : (r = r.index) < n ? (t.flags |= 2, n) : r : (t.flags |= 1048576, n);
		}
		function s(t) {
			return e && t.alternate === null && (t.flags |= 0x8000002), t;
		}
		function c(e, t, n, r) {
			return t = t === null || t.tag !== 6 ? tl(n, e.mode, r) : i(t, n), t.return = e, t;
		}
		function l(e, t, n, r) {
			var a = n.type;
			return a === D ? (e = d(e, t, n.props.children, r, n.key), Cd(e, n), e) : (t = t !== null && (t.elementType === a || typeof a == "object" && a && a.$$typeof === ie && gd(a) === t.type) ? i(t, n.props) : Ec(n.type, n.key, n.props, null, e.mode, r), Cd(t, n), t.return = e, t);
		}
		function u(e, t, n, r) {
			return t = t === null || t.tag !== 4 || t.stateNode.containerInfo !== n.containerInfo || t.stateNode.implementation !== n.implementation ? rl(n, e.mode, r) : i(t, n.children || []), t.return = e, t;
		}
		function d(e, t, n, r, a) {
			return t = t === null || t.tag !== 7 ? el(n, e.mode, r, a) : i(t, n), t.return = e, t;
		}
		function f(e, t, n) {
			if (typeof t == "string" && t !== "" || typeof t == "number" || typeof t == "bigint") return t = tl("" + t, e.mode, n), t.return = e, t;
			if (typeof t == "object" && t) {
				switch (t.$$typeof) {
					case T: return n = Ec(t.type, t.key, t.props, null, e.mode, n), Cd(n, t), n.return = e, n;
					case E: return t = rl(t, e.mode, n), t.return = e, t;
					case ie: return t = gd(t), f(e, t, n);
				}
				if (pe(t) || ue(t)) return t = el(t, e.mode, n, null), t.return = e, t;
				if (typeof t.then == "function") return f(e, Sd(t), n);
				if (t.$$typeof === A) return f(e, gu(e, t), n);
				wd(e, t);
			}
			return null;
		}
		function p(e, t, n, r) {
			var i = t === null ? null : t.key;
			if (typeof n == "string" && n !== "" || typeof n == "number" || typeof n == "bigint") return i === null ? c(e, t, "" + n, r) : null;
			if (typeof n == "object" && n) {
				switch (n.$$typeof) {
					case T: return n.key === i ? l(e, t, n, r) : null;
					case E: return n.key === i ? u(e, t, n, r) : null;
					case ie: return n = gd(n), p(e, t, n, r);
				}
				if (pe(n) || ue(n)) return i === null ? d(e, t, n, r, null) : null;
				if (typeof n.then == "function") return p(e, t, Sd(n), r);
				if (n.$$typeof === A) return p(e, t, gu(e, n), r);
				wd(e, n);
			}
			return null;
		}
		function m(e, t, n, r, i) {
			if (typeof r == "string" && r !== "" || typeof r == "number" || typeof r == "bigint") return e = e.get(n) || null, c(t, e, "" + r, i);
			if (typeof r == "object" && r) {
				switch (r.$$typeof) {
					case T: return e = e.get(r.key === null ? n : r.key) || null, l(t, e, r, i);
					case E: return e = e.get(r.key === null ? n : r.key) || null, u(t, e, r, i);
					case ie: return r = gd(r), m(e, t, n, r, i);
				}
				if (pe(r) || ue(r)) return e = e.get(n) || null, d(t, e, r, i, null);
				if (typeof r.then == "function") return m(e, t, n, Sd(r), i);
				if (r.$$typeof === A) return m(e, t, n, gu(t, r), i);
				wd(t, r);
			}
			return null;
		}
		function h(c, l, u, d) {
			if (typeof u == "object" && u && u.type === D && u.key === null && u.props.ref === void 0 && (u = u.props.children), typeof u == "object" && u) {
				switch (u.$$typeof) {
					case T:
						e: {
							for (var g = u.key; l !== null;) {
								if (l.key === g) {
									if ((g = u.type) === D) {
										if (l.tag === 7) {
											n(c, l.sibling), d = i(l, u.props.children), Cd(d, u), d.return = c, c = d;
											break e;
										}
									} else if (l.elementType === g || typeof g == "object" && g && g.$$typeof === ie && gd(g) === l.type) {
										n(c, l.sibling), d = i(l, u.props), Cd(d, u), d.return = c, c = d;
										break e;
									}
									n(c, l);
									break;
								}
								t(c, l), l = l.sibling;
							}
							d = u.type === D ? el(u.props.children, c.mode, d, u.key) : Ec(u.type, u.key, u.props, null, c.mode, d), Cd(d, u), d.return = c, c = d;
						}
						return s(c);
					case E:
						e: {
							for (g = u.key; l !== null;) {
								if (l.key === g) {
									if (l.tag === 4 && l.stateNode.containerInfo === u.containerInfo && l.stateNode.implementation === u.implementation) {
										n(c, l.sibling), d = i(l, u.children || []), d.return = c, c = d;
										break e;
									}
									n(c, l);
									break;
								}
								t(c, l), l = l.sibling;
							}
							d = rl(u, c.mode, d), d.return = c, c = d;
						}
						return s(c);
					case ie: return u = gd(u), h(c, l, u, d);
				}
				if (pe(u)) return function(i, a, s, c) {
					for (var l = null, u = null, d = a, h = a = 0, g = null; d !== null && h < s.length; h++) {
						d.index > h ? (g = d, d = null) : g = d.sibling;
						var _ = p(i, d, s[h], c);
						if (_ === null) {
							d === null && (d = g);
							break;
						}
						e && d && _.alternate === null && t(i, d), a = o(_, a, h), u === null ? l = _ : u.sibling = _, u = _, d = g;
					}
					if (h === s.length) return n(i, d), H && hl(i, h), l;
					if (d === null) {
						for (; h < s.length; h++) (d = f(i, s[h], c)) !== null && (a = o(d, a, h), u === null ? l = d : u.sibling = d, u = d);
						return H && hl(i, h), l;
					}
					for (d = r(d); h < s.length; h++) (g = m(d, i, h, s[h], c)) !== null && (e && (_ = g.alternate) !== null && d.delete(_.key === null ? h : _.key), a = o(g, a, h), u === null ? l = g : u.sibling = g, u = g);
					return e && d.forEach(function(e) {
						return t(i, e);
					}), H && hl(i, h), l;
				}(c, l, u, d);
				if (ue(u)) {
					if (typeof (g = ue(u)) != "function") throw Error(a(150));
					return u = g.call(u), function(i, s, c, l) {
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
						if (v.done) return n(i, h), H && hl(i, g), u;
						if (h === null) {
							for (; !v.done; g++, v = c.next()) (v = f(i, v.value, l)) !== null && (s = o(v, s, g), d === null ? u = v : d.sibling = v, d = v);
							return H && hl(i, g), u;
						}
						for (h = r(h); !v.done; g++, v = c.next()) (v = m(h, i, g, v.value, l)) !== null && (e && (_ = v.alternate) !== null && h.delete(_.key === null ? g : _.key), s = o(v, s, g), d === null ? u = v : d.sibling = v, d = v);
						return e && h.forEach(function(e) {
							return t(i, e);
						}), H && hl(i, g), u;
					}(c, l, u, d);
				}
				if (typeof u.then == "function") return h(c, l, Sd(u), d);
				if (u.$$typeof === A) return h(c, l, gu(c, u), d);
				wd(c, u);
			}
			return typeof u == "string" && u !== "" || typeof u == "number" || typeof u == "bigint" ? (u = "" + u, l !== null && l.tag === 6 ? (n(c, l.sibling), d = i(l, u)) : (n(c, l), d = tl(u, c.mode, d)), d.return = c, c = d, s(c)) : n(c, l);
		}
		return function(e, t, n, r) {
			try {
				xd = 0;
				var i = h(e, t, n, r);
				return bd = null, i;
			} catch (t) {
				if (t === ud || t === fd) throw t;
				var a = Sc(29, t, null, e.mode);
				return a.lanes = r, a.return = e, a;
			}
		};
	}
	var Ed = Td(!0), ef = Td(!1), tf = !1;
	function nf(e) {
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
	function rf(e, t) {
		e = e.updateQueue, t.updateQueue === e && (t.updateQueue = {
			baseState: e.baseState,
			firstBaseUpdate: e.firstBaseUpdate,
			lastBaseUpdate: e.lastBaseUpdate,
			shared: e.shared,
			callbacks: null
		});
	}
	function af(e) {
		return {
			lane: e,
			tag: 0,
			payload: null,
			callback: null,
			next: null
		};
	}
	function of(e, t, n) {
		var r = e.updateQueue;
		if (r === null) return null;
		if (r = r.shared, K & 2) {
			var i = r.pending;
			return i === null ? t.next = t : (t.next = i.next, i.next = t), r.pending = t, t = yc(e), vc(e, null, n), t;
		}
		return hc(e, r, t, n), yc(e);
	}
	function sf(e, t, n) {
		if ((t = t.updateQueue) !== null && (t = t.shared, n & 4194048)) {
			var r = t.lanes;
			r &= e.pendingLanes, n |= r, t.lanes = n, ln(e, n);
		}
	}
	function cf(e, t) {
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
	var lf = !1;
	function uf() {
		if (lf) {
			var e = nd;
			if (e !== null) throw e;
		}
	}
	function df(e, t, n, r) {
		lf = !1;
		var i = e.updateQueue;
		tf = !1;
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
					f !== 0 && f === td && (lf = !0), u !== null && (u = u.next = {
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
								d = C({}, d, f);
								break e;
							case 2: tf = !0;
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
			u === null && (c = d), i.baseState = c, i.firstBaseUpdate = l, i.lastBaseUpdate = u, a === null && (i.shared.lanes = 0), yy |= o, e.lanes = o, e.memoizedState = d;
		}
	}
	function ff(e, t) {
		if (typeof e != "function") throw Error(a(191, e));
		e.call(t);
	}
	function pf(e, t) {
		var n = e.callbacks;
		if (n !== null) for (e.callbacks = null, e = 0; e < n.length; e++) ff(n[e], t);
	}
	var mf = _e(null), hf = _e(0);
	function gf(e, t) {
		e = _y, F(hf, e), F(mf, t), _y = e | t.baseLanes;
	}
	function _f() {
		F(hf, _y), F(mf, mf.current);
	}
	function vf() {
		_y = hf.current, ve(mf), ve(hf);
	}
	var yf = _e(null), bf = null;
	function xf(e) {
		var t = e.alternate;
		F(Ef, Ef.current & 1), F(yf, e), bf === null && (t === null || mf.current !== null || t.memoizedState !== null) && (bf = e);
	}
	function Sf(e) {
		F(Ef, Ef.current), F(yf, e), bf === null && (bf = e);
	}
	function Cf(e) {
		e.tag === 22 ? (F(Ef, Ef.current), F(yf, e), bf === null && (bf = e)) : wf();
	}
	function wf() {
		F(Ef, Ef.current), F(yf, yf.current);
	}
	function Tf(e) {
		ve(yf), bf === e && (bf = null), ve(Ef);
	}
	var Ef = _e(0);
	function ep(e, t) {
		F(yf, yf.current), F(Ef, t);
	}
	function tp(e) {
		ve(Ef), ve(yf), bf === e && (bf = null);
	}
	function np(e) {
		for (var t = e; t !== null;) {
			if (t.tag === 13) {
				var n = t.memoizedState;
				if (n !== null && ((n = n.dehydrated) === null || c8(n) || l8(n))) return t;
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
	var rp = 0, U = null, W = null, ip = null, ap = !1, op = !1, sp = !1, cp = 0, lp = 0, up = null, dp = 0;
	function fp() {
		throw Error(a(321));
	}
	function pp(e, t) {
		if (t === null) return !1;
		for (var n = 0; n < t.length && n < e.length; n++) if (!is(e[n], t[n])) return !1;
		return !0;
	}
	function mp(e, t, n, r, i, a) {
		return rp = a, U = t, t.memoizedState = null, t.updateQueue = null, t.lanes = 0, N.H = e === null || e.memoizedState === null ? rg : ig, sp = !1, a = n(r, i), sp = !1, op && (a = gp(t, n, r, i)), hp(e), a;
	}
	function hp(e) {
		N.H = ng;
		var t = W !== null && W.next !== null;
		if (rp = 0, ip = W = U = null, ap = !1, lp = 0, up = null, t) throw Error(a(300));
		e === null || xg || (e = e.dependencies) !== null && pu(e) && (xg = !0);
	}
	function gp(e, t, n, r) {
		U = e;
		var i = 0;
		do {
			if (op && (up = null), lp = 0, op = !1, 25 <= i) throw Error(a(301));
			if (i += 1, ip = W = null, e.updateQueue != null) {
				var o = e.updateQueue;
				o.lastEffect = null, o.events = null, o.stores = null, o.memoCache != null && (o.memoCache.index = 0);
			}
			N.H = ag, o = t(n, r);
		} while (op);
		return o;
	}
	function _p() {
		var e = N.H, t = e.useState()[0];
		return t = typeof t.then == "function" ? wp(t) : t, e = e.useState()[0], (W === null ? null : W.memoizedState) !== e && (U.flags |= 1024), t;
	}
	function vp() {
		var e = cp !== 0;
		return cp = 0, e;
	}
	function yp(e, t, n) {
		t.updateQueue = e.updateQueue, t.flags &= -2053, e.lanes &= ~n;
	}
	function bp(e) {
		if (ap) {
			for (e = e.memoizedState; e !== null;) {
				var t = e.queue;
				t !== null && (t.pending = null), e = e.next;
			}
			ap = !1;
		}
		rp = 0, ip = W = U = null, op = !1, lp = cp = 0, up = null;
	}
	function xp() {
		var e = {
			memoizedState: null,
			baseState: null,
			baseQueue: null,
			queue: null,
			next: null
		};
		return ip === null ? U.memoizedState = ip = e : ip = ip.next = e, ip;
	}
	function Sp() {
		if (W === null) {
			var e = U.alternate;
			e = e === null ? null : e.memoizedState;
		} else e = W.next;
		var t = ip === null ? U.memoizedState : ip.next;
		if (t !== null) ip = t, W = e;
		else {
			if (e === null) throw U.alternate === null ? Error(a(467)) : Error(a(310));
			W = e, e = {
				memoizedState: W.memoizedState,
				baseState: W.baseState,
				baseQueue: W.baseQueue,
				queue: W.queue,
				next: null
			}, ip === null ? U.memoizedState = ip = e : ip = ip.next = e;
		}
		return ip;
	}
	function Cp() {
		return {
			lastEffect: null,
			events: null,
			stores: null,
			memoCache: null
		};
	}
	function wp(e) {
		var t = lp;
		return lp += 1, up === null && (up = []), e = hd(up, e, t), t = U, (ip === null ? t.memoizedState : ip.next) === null && (t = t.alternate, N.H = t === null || t.memoizedState === null ? rg : ig), e;
	}
	function Tp(e) {
		if (typeof e == "object" && e) {
			if (typeof e.then == "function") return wp(e);
			if (e.$$typeof === ce) return;
			if (e.$$typeof === A) return hu(e);
		}
		throw Error(a(438, String(e)));
	}
	function Ep(e) {
		var t = null, n = U.updateQueue;
		if (n !== null && (t = n.memoCache), t == null) {
			var r = U.alternate;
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
		}, n === null && (n = Cp(), U.updateQueue = n), n.memoCache = t, (n = t.data[t.index]) === void 0) for (n = t.data[t.index] = Array(e), r = 0; r < e; r++) n[r] = oe;
		return t.index++, n;
	}
	function em(e, t) {
		return typeof t == "function" ? t(e) : t;
	}
	function tm(e) {
		return nm(Sp(), W, e);
	}
	function nm(e, t, n) {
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
				if (f === u.lane ? (rp & f) === f : (Y & f) === f) {
					var p = u.revertLane;
					if (p === 0) l !== null && (l = l.next = {
						lane: 0,
						revertLane: 0,
						gesture: null,
						action: u.action,
						hasEagerState: u.hasEagerState,
						eagerState: u.eagerState,
						next: null
					}), f === td && (d = !0);
					else if ((rp & p) === p) {
						u = u.next, p === td && (d = !0);
						continue;
					} else f = {
						lane: 0,
						revertLane: u.revertLane,
						gesture: null,
						action: u.action,
						hasEagerState: u.hasEagerState,
						eagerState: u.eagerState,
						next: null
					}, l === null ? (c = l = f, s = o) : l = l.next = f, U.lanes |= p, yy |= p;
					f = u.action, sp && n(o, f), o = u.hasEagerState ? u.eagerState : n(o, f);
				} else p = {
					lane: f,
					revertLane: u.revertLane,
					gesture: u.gesture,
					action: u.action,
					hasEagerState: u.hasEagerState,
					eagerState: u.eagerState,
					next: null
				}, l === null ? (c = l = p, s = o) : l = l.next = p, U.lanes |= f, yy |= f;
				u = u.next;
			} while (u !== null && u !== t);
			if (l === null ? s = o : l.next = c, !is(o, e.memoizedState) && (xg = !0, d && (n = nd) !== null)) throw n;
			e.memoizedState = o, e.baseState = s, e.baseQueue = l, r.lastRenderedState = o;
		}
		return i === null && (r.lanes = 0), [e.memoizedState, r.dispatch];
	}
	function rm(e) {
		var t = Sp(), n = t.queue;
		if (n === null) throw Error(a(311));
		n.lastRenderedReducer = e;
		var r = n.dispatch, i = n.pending, o = t.memoizedState;
		if (i !== null) {
			n.pending = null;
			var s = i = i.next;
			do
				o = e(o, s.action), s = s.next;
			while (s !== i);
			is(o, t.memoizedState) || (xg = !0), t.memoizedState = o, t.baseQueue === null && (t.baseState = o), n.lastRenderedState = o;
		}
		return [o, r];
	}
	function im(e, t, n) {
		var r = U, i = Sp(), o = H;
		if (o) {
			if (n === void 0) throw Error(a(407));
			n = n();
		} else n = t();
		var s = !is((W || i).memoizedState, n);
		if (s && (i.memoizedState = n, xg = !0), i = i.queue, nh(sm.bind(null, r, i, e), [e]), e = i.getSnapshot !== t || s || ip !== null && !!(ip.memoizedState.tag & 1), wm(e ? 9 : 8, { destroy: void 0 }, om.bind(null, r, i, n, t), null), e) {
			if (r.flags |= 2048, q === null) throw Error(a(349));
			o || rp & 127 || am(r, t, n);
		}
		return n;
	}
	function am(e, t, n) {
		e.flags |= 16384, e = {
			getSnapshot: t,
			value: n
		}, (t = U.updateQueue) === null ? (t = Cp(), U.updateQueue = t, t.stores = [e]) : (n = t.stores) === null ? t.stores = [e] : n.push(e);
	}
	function om(e, t, n, r) {
		t.value = n, t.getSnapshot = r, cm(t) && lm(e);
	}
	function sm(e, t, n) {
		return n(function() {
			cm(t) && lm(e);
		});
	}
	function cm(e) {
		var t = e.getSnapshot;
		e = e.value;
		try {
			var n = t();
			return !is(e, n);
		} catch {
			return !0;
		}
	}
	function lm(e) {
		var t = _c(e, 2);
		t !== null && b2(t, e, 2);
	}
	function um(e) {
		var t = xp();
		if (typeof e == "function") {
			var n = e;
			if (e = n(), sp) {
				xt(!0);
				try {
					n();
				} finally {
					xt(!1);
				}
			}
		}
		return t.memoizedState = t.baseState = e, t.queue = {
			pending: null,
			lanes: 0,
			dispatch: null,
			lastRenderedReducer: em,
			lastRenderedState: e
		}, t;
	}
	function dm(e, t, n, r) {
		return e.baseState = n, nm(e, W, typeof r == "function" ? r : em);
	}
	function fm(e, t, n, r, i) {
		if (Eh(e)) throw Error(a(485));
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
			N.T === null ? o.isTransition = !1 : n(!0), r(o), (n = t.pending) === null ? (o.next = t.pending = o, pm(t, o)) : (o.next = n.next, t.pending = n.next = o);
		}
	}
	function pm(e, t) {
		var n = t.action, r = t.payload, i = e.state;
		if (t.isTransition) {
			var a = N.T, o = {};
			o.types = a === null ? null : a.types, N.T = o;
			try {
				var s = n(i, r), c = N.S;
				c !== null && c(o, s), mm(e, t, s);
			} catch (n) {
				gm(e, t, n);
			} finally {
				a !== null && o.types !== null && (a.types = o.types), N.T = a;
			}
		} else try {
			a = n(i, r), mm(e, t, a);
		} catch (n) {
			gm(e, t, n);
		}
	}
	function mm(e, t, n) {
		typeof n == "object" && n && typeof n.then == "function" ? n.then(function(n) {
			hm(e, t, n);
		}, function(n) {
			return gm(e, t, n);
		}) : hm(e, t, n);
	}
	function hm(e, t, n) {
		t.status = "fulfilled", t.value = n, _m(t), e.state = n, (t = e.pending) !== null && ((n = t.next) === t ? e.pending = null : (n = n.next, t.next = n, pm(e, n)));
	}
	function gm(e, t, n) {
		var r = e.pending;
		if (e.pending = null, r !== null) {
			r = r.next;
			do
				t.status = "rejected", t.reason = n, _m(t), t = t.next;
			while (t !== r);
		}
		e.action = null;
	}
	function _m(e) {
		e = e.listeners;
		for (var t = 0; t < e.length; t++) (0, e[t])();
	}
	function vm(e, t) {
		return t;
	}
	function ym(e, t) {
		if (H) {
			var n = q.formState;
			if (n !== null) {
				e: {
					var r = U;
					if (H) {
						if (xl) {
							t: {
								for (var i = xl, a = Cl; i.nodeType !== 8;) if (!a || (i = d8(i.nextSibling)) === null) {
									i = null;
									break t;
								}
								a = i.data, i = a === "F!" || a === "F" ? i : null;
							}
							if (i) {
								xl = d8(i.nextSibling), r = i.data === "F!";
								break e;
							}
						}
						Tl(r);
					}
					r = !1;
				}
				r && (t = n[0]);
			}
		}
		return n = xp(), n.memoizedState = n.baseState = t, r = {
			pending: null,
			lanes: 0,
			dispatch: null,
			lastRenderedReducer: vm,
			lastRenderedState: t
		}, n.queue = r, n = Ch.bind(null, U, r), r.dispatch = n, r = um(!1), a = Th.bind(null, U, !1, r.queue), r = xp(), i = {
			state: t,
			dispatch: null,
			action: e,
			pending: null
		}, r.queue = i, n = fm.bind(null, U, i, a, n), i.dispatch = n, r.memoizedState = e, [
			t,
			n,
			!1
		];
	}
	function bm(e) {
		return xm(Sp(), W, e);
	}
	function xm(e, t, n) {
		if (t = nm(e, t, vm)[0], e = tm(em)[0], typeof t == "object" && t && typeof t.then == "function") try {
			var r = wp(t);
		} catch (e) {
			throw e === ud ? fd : e;
		}
		else r = t;
		t = Sp();
		var i = t.queue, a = i.dispatch;
		return n !== t.memoizedState && (U.flags |= 2048, wm(9, { destroy: void 0 }, Sm.bind(null, i, n), null)), [
			r,
			a,
			e
		];
	}
	function Sm(e, t) {
		e.action = t;
	}
	function Cm(e) {
		var t = Sp(), n = W;
		if (n !== null) return xm(t, n, e);
		Sp(), t = t.memoizedState, n = Sp();
		var r = n.queue.dispatch;
		return n.memoizedState = e, [
			t,
			r,
			!1
		];
	}
	function wm(e, t, n, r) {
		return e = {
			tag: e,
			create: n,
			deps: r,
			inst: t,
			next: null
		}, (t = U.updateQueue) === null && (t = Cp(), U.updateQueue = t), (n = t.lastEffect) === null ? t.lastEffect = e.next = e : (r = n.next, n.next = e, e.next = r, t.lastEffect = e), e;
	}
	function Tm() {
		return Sp().memoizedState;
	}
	function Em(e, t, n, r) {
		var i = xp();
		U.flags |= e, i.memoizedState = wm(1 | t, { destroy: void 0 }, n, r === void 0 ? null : r);
	}
	function eh(e, t, n, r) {
		var i = Sp();
		r = r === void 0 ? null : r;
		var a = i.memoizedState.inst;
		W !== null && r !== null && pp(r, W.memoizedState.deps) ? i.memoizedState = wm(t, a, n, r) : (U.flags |= e, i.memoizedState = wm(1 | t, a, n, r));
	}
	function th(e, t) {
		Em(8390656, 8, e, t);
	}
	function nh(e, t) {
		eh(2048, 8, e, t);
	}
	function rh(e) {
		var t = Sp().memoizedState;
		return function(e) {
			U.flags |= 4;
			var t = U.updateQueue;
			if (t === null) t = Cp(), U.updateQueue = t, t.events = [e];
			else {
				var n = t.events;
				n === null ? t.events = [e] : n.push(e);
			}
		}({
			ref: t,
			nextImpl: e
		}), function() {
			if (K & 2) throw Error(a(440));
			return t.impl.apply(void 0, arguments);
		};
	}
	function ih(e, t) {
		return eh(4, 2, e, t);
	}
	function ah(e, t) {
		return eh(4, 4, e, t);
	}
	function oh(e, t) {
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
	function sh(e, t, n) {
		n = n == null ? null : n.concat([e]), eh(4, 4, oh.bind(null, t, e), n);
	}
	function ch() {}
	function lh(e, t) {
		var n = Sp();
		t = t === void 0 ? null : t;
		var r = n.memoizedState;
		return t !== null && pp(t, r[1]) ? r[0] : (n.memoizedState = [e, t], e);
	}
	function uh(e, t) {
		var n = Sp();
		t = t === void 0 ? null : t;
		var r = n.memoizedState;
		if (t !== null && pp(t, r[1])) return r[0];
		if (r = e(), sp) {
			xt(!0);
			try {
				e();
			} finally {
				xt(!1);
			}
		}
		return n.memoizedState = [r, t], r;
	}
	function dh(e, t, n) {
		return n === void 0 || rp & 0x40000000 && !(Y & 261930) ? e.memoizedState = t : (e.memoizedState = n, e = v2(), U.lanes |= e, yy |= e, n);
	}
	function fh(e, t, n, r) {
		return is(n, t) ? n : mf.current === null ? !(rp & 106) || rp & 0x40000000 && !(Y & 261930) ? (xg = !0, e.memoizedState = n) : (e = v2(), U.lanes |= e, yy |= e, t) : (e = dh(e, n, r), is(e, t) || (xg = !0), e);
	}
	function ph(e, t, n, r, i) {
		var a = P.p;
		P.p = a !== 0 && 8 > a ? a : 8;
		var o = N.T, s = {};
		s.types = o === null ? null : o.types, N.T = s, Th(e, !1, t, n);
		try {
			var c = i(), l = N.S;
			l !== null && l(s, c), typeof c == "object" && c && typeof c.then == "function" ? wh(e, t, id(c, r), _2(e)) : wh(e, t, r, _2(e));
		} catch (n) {
			wh(e, t, {
				then: function() {},
				status: "rejected",
				reason: n
			}, _2());
		} finally {
			P.p = a, o !== null && s.types !== null && (o.types = s.types), N.T = o;
		}
	}
	function mh() {}
	function hh(e, t, n, r) {
		if (e.tag !== 5) throw Error(a(476));
		ph(e, gh(e).queue, t, me, n === null ? mh : function() {
			return _h(e), n(r);
		});
	}
	function gh(e) {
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
				lastRenderedReducer: em,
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
				lastRenderedReducer: em,
				lastRenderedState: n
			},
			next: null
		}, e.memoizedState = t, (e = e.alternate) !== null && (e.memoizedState = t), t;
	}
	function _h(e) {
		var t = gh(e);
		t.next === null && (t = e.alternate.memoizedState), wh(e, t.next.queue, {}, _2());
	}
	function vh() {
		return hu(Cx);
	}
	function yh() {
		return Sp().memoizedState;
	}
	function bh() {
		return Sp().memoizedState;
	}
	function xh(e) {
		for (var t = e.return; t !== null;) {
			switch (t.tag) {
				case 24:
				case 3:
					var n = _2();
					e = af(n);
					var r = of(t, e, n);
					r !== null && (b2(r, t, n), sf(r, t, n)), t = { cache: Su() }, e.payload = t;
					return;
			}
			t = t.return;
		}
	}
	function Sh(e, t, n) {
		var r = _2();
		n = {
			lane: r,
			revertLane: 0,
			gesture: null,
			action: n,
			hasEagerState: !1,
			eagerState: null,
			next: null
		}, Eh(e) ? eg(t, n) : (n = gc(e, t, n, r)) !== null && (b2(n, e, r), tg(n, t, r));
	}
	function Ch(e, t, n) {
		wh(e, t, n, _2());
	}
	function wh(e, t, n, r) {
		var i = {
			lane: r,
			revertLane: 0,
			gesture: null,
			action: n,
			hasEagerState: !1,
			eagerState: null,
			next: null
		};
		if (Eh(e)) eg(t, i);
		else {
			var a = e.alternate;
			if (e.lanes === 0 && (a === null || a.lanes === 0) && (a = t.lastRenderedReducer) !== null) try {
				var o = t.lastRenderedState, s = a(o, n);
				if (i.hasEagerState = !0, i.eagerState = s, is(s, o)) return hc(e, t, i, 0), q === null && mc(), !1;
			} catch {}
			if ((n = gc(e, t, i, r)) !== null) return b2(n, e, r), tg(n, t, r), !0;
		}
		return !1;
	}
	function Th(e, t, n, r) {
		if (r = {
			lane: 2,
			revertLane: h3(),
			gesture: null,
			action: r,
			hasEagerState: !1,
			eagerState: null,
			next: null
		}, Eh(e)) {
			if (t) throw Error(a(479));
		} else (t = gc(e, n, r, 2)) !== null && b2(t, e, 2);
	}
	function Eh(e) {
		var t = e.alternate;
		return e === U || t !== null && t === U;
	}
	function eg(e, t) {
		op = ap = !0;
		var n = e.pending;
		n === null ? t.next = t : (t.next = n.next, n.next = t), e.pending = t;
	}
	function tg(e, t, n) {
		if (n & 4194048) {
			var r = t.lanes;
			r &= e.pendingLanes, n |= r, t.lanes = n, ln(e, n);
		}
	}
	var ng = {
		readContext: hu,
		use: Tp,
		useCallback: fp,
		useContext: fp,
		useEffect: fp,
		useImperativeHandle: fp,
		useLayoutEffect: fp,
		useInsertionEffect: fp,
		useMemo: fp,
		useReducer: fp,
		useRef: fp,
		useState: fp,
		useDebugValue: fp,
		useDeferredValue: fp,
		useTransition: fp,
		useSyncExternalStore: fp,
		useId: fp,
		useHostTransitionStatus: fp,
		useFormState: fp,
		useActionState: fp,
		useOptimistic: fp,
		useMemoCache: fp,
		useCacheRefresh: fp,
		useEffectEvent: fp
	}, rg = {
		readContext: hu,
		use: Tp,
		useCallback: function(e, t) {
			return xp().memoizedState = [e, t === void 0 ? null : t], e;
		},
		useContext: hu,
		useEffect: th,
		useImperativeHandle: function(e, t, n) {
			n = n == null ? null : n.concat([e]), Em(4194308, 4, oh.bind(null, t, e), n);
		},
		useLayoutEffect: function(e, t) {
			return Em(4194308, 4, e, t);
		},
		useInsertionEffect: function(e, t) {
			Em(4, 2, e, t);
		},
		useMemo: function(e, t) {
			var n = xp();
			t = t === void 0 ? null : t;
			var r = e();
			if (sp) {
				xt(!0);
				try {
					e();
				} finally {
					xt(!1);
				}
			}
			return n.memoizedState = [r, t], r;
		},
		useReducer: function(e, t, n) {
			var r = xp();
			if (n !== void 0) {
				var i = n(t);
				if (sp) {
					xt(!0);
					try {
						n(t);
					} finally {
						xt(!1);
					}
				}
			} else i = t;
			return r.memoizedState = r.baseState = i, e = {
				pending: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: e,
				lastRenderedState: i
			}, r.queue = e, e = e.dispatch = Sh.bind(null, U, e), [r.memoizedState, e];
		},
		useRef: function(e) {
			var t = xp();
			return e = { current: e }, t.memoizedState = e;
		},
		useState: function(e) {
			e = um(e);
			var t = e.queue, n = Ch.bind(null, U, t);
			return t.dispatch = n, [e.memoizedState, n];
		},
		useDebugValue: ch,
		useDeferredValue: function(e, t) {
			return dh(xp(), e, t);
		},
		useTransition: function() {
			var e = um(!1);
			return e = ph.bind(null, U, e.queue, !0, !1), xp().memoizedState = e, [!1, e];
		},
		useSyncExternalStore: function(e, t, n) {
			var r = U, i = xp();
			if (H) {
				if (n === void 0) throw Error(a(407));
				n = n();
			} else {
				if (n = t(), q === null) throw Error(a(349));
				Y & 127 || am(r, t, n);
			}
			i.memoizedState = n;
			var o = {
				value: n,
				getSnapshot: t
			};
			return i.queue = o, th(sm.bind(null, r, o, e), [e]), r.flags |= 2048, wm(9, { destroy: void 0 }, om.bind(null, r, o, n, t), null), n;
		},
		useId: function() {
			var e = xp(), t = q.identifierPrefix;
			if (H) {
				var n = ml, r = pl;
				n = (r & ~(1 << 32 - R(r) - 1)).toString(32) + n, t = "_" + t + "R_" + n, n = cp++, 0 < n && (t += "H" + n.toString(32)), t += "_";
			} else n = dp++, t = "_" + t + "r_" + n.toString(32) + "_";
			return e.memoizedState = t;
		},
		useHostTransitionStatus: vh,
		useFormState: ym,
		useActionState: ym,
		useOptimistic: function(e) {
			var t = xp();
			t.memoizedState = t.baseState = e;
			var n = {
				pending: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: null,
				lastRenderedState: null
			};
			return t.queue = n, t = Th.bind(null, U, !0, n), n.dispatch = t, [e, t];
		},
		useMemoCache: Ep,
		useCacheRefresh: function() {
			return xp().memoizedState = xh.bind(null, U);
		},
		useEffectEvent: function(e) {
			var t = xp(), n = { impl: e };
			return t.memoizedState = n, function() {
				if (K & 2) throw Error(a(440));
				return n.impl.apply(void 0, arguments);
			};
		}
	}, ig = {
		readContext: hu,
		use: Tp,
		useCallback: lh,
		useContext: hu,
		useEffect: nh,
		useImperativeHandle: sh,
		useInsertionEffect: ih,
		useLayoutEffect: ah,
		useMemo: uh,
		useReducer: tm,
		useRef: Tm,
		useState: function() {
			return tm(em);
		},
		useDebugValue: ch,
		useDeferredValue: function(e, t) {
			return fh(Sp(), W.memoizedState, e, t);
		},
		useTransition: function() {
			var e = tm(em)[0], t = Sp().memoizedState;
			return [typeof e == "boolean" ? e : wp(e), t];
		},
		useSyncExternalStore: im,
		useId: yh,
		useHostTransitionStatus: vh,
		useFormState: bm,
		useActionState: bm,
		useOptimistic: function(e, t) {
			return dm(Sp(), W, e, t);
		},
		useMemoCache: Ep,
		useCacheRefresh: bh,
		useEffectEvent: rh
	}, ag = {
		readContext: hu,
		use: Tp,
		useCallback: lh,
		useContext: hu,
		useEffect: nh,
		useImperativeHandle: sh,
		useInsertionEffect: ih,
		useLayoutEffect: ah,
		useMemo: uh,
		useReducer: rm,
		useRef: Tm,
		useState: function() {
			return rm(em);
		},
		useDebugValue: ch,
		useDeferredValue: function(e, t) {
			var n = Sp();
			return W === null ? dh(n, e, t) : fh(n, W.memoizedState, e, t);
		},
		useTransition: function() {
			var e = rm(em)[0], t = Sp().memoizedState;
			return [typeof e == "boolean" ? e : wp(e), t];
		},
		useSyncExternalStore: im,
		useId: yh,
		useHostTransitionStatus: vh,
		useFormState: Cm,
		useActionState: Cm,
		useOptimistic: function(e, t) {
			var n = Sp();
			return W === null ? (n.baseState = e, [e, n.queue.dispatch]) : dm(n, W, e, t);
		},
		useMemoCache: Ep,
		useCacheRefresh: bh,
		useEffectEvent: rh
	};
	function og(e, t, n, r) {
		t = e.memoizedState, n = n(r, t), n = n == null ? t : C({}, t, n), e.memoizedState = n, e.lanes === 0 && (e.updateQueue.baseState = n);
	}
	var sg = {
		enqueueSetState: function(e, t, n) {
			e = e._reactInternals;
			var r = _2(), i = af(r);
			i.payload = t, n != null && (i.callback = n), (t = of(e, i, r)) !== null && (b2(t, e, r), sf(t, e, r));
		},
		enqueueReplaceState: function(e, t, n) {
			e = e._reactInternals;
			var r = _2(), i = af(r);
			i.tag = 1, i.payload = t, n != null && (i.callback = n), (t = of(e, i, r)) !== null && (b2(t, e, r), sf(t, e, r));
		},
		enqueueForceUpdate: function(e, t) {
			e = e._reactInternals;
			var n = _2(), r = af(n);
			r.tag = 2, t != null && (r.callback = t), (t = of(e, r, n)) !== null && (b2(t, e, n), sf(t, e, n));
		}
	};
	function cg(e, t, n, r, i, a, o) {
		return typeof (e = e.stateNode).shouldComponentUpdate == "function" ? e.shouldComponentUpdate(r, a, o) : t.prototype && t.prototype.isPureReactComponent ? !as(n, r) || !as(i, a) : !0;
	}
	function lg(e, t, n, r) {
		e = t.state, typeof t.componentWillReceiveProps == "function" && t.componentWillReceiveProps(n, r), typeof t.UNSAFE_componentWillReceiveProps == "function" && t.UNSAFE_componentWillReceiveProps(n, r), t.state !== e && sg.enqueueReplaceState(t, t.state, null);
	}
	function ug(e, t) {
		var n = t;
		if ("ref" in t) for (var r in n = {}, t) r !== "ref" && (n[r] = t[r]);
		if (e = e.defaultProps) for (var i in n === t && (n = C({}, n)), e) n[i] === void 0 && (n[i] = e[i]);
		return n;
	}
	function dg(e) {
		uc(e);
	}
	function fg(e) {
		console.error(e);
	}
	function pg(e) {
		uc(e);
	}
	function mg(e, t) {
		try {
			(0, e.onUncaughtError)(t.value, { componentStack: t.stack });
		} catch (e) {
			setTimeout(function() {
				throw e;
			});
		}
	}
	function hg(e, t, n) {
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
	function gg(e, t, n) {
		return n = af(n), n.tag = 3, n.payload = { element: null }, n.callback = function() {
			mg(e, t);
		}, n;
	}
	function _g(e) {
		return e = af(e), e.tag = 3, e;
	}
	function vg(e, t, n, r) {
		var i = n.type.getDerivedStateFromError;
		if (typeof i == "function") {
			var a = r.value;
			e.payload = function() {
				return i(a);
			}, e.callback = function() {
				hg(t, n, r);
			};
		}
		var o = n.stateNode;
		o !== null && typeof o.componentDidCatch == "function" && (e.callback = function() {
			hg(t, n, r), typeof i != "function" && (i2 === null ? i2 = /* @__PURE__ */ new Set([this]) : i2.add(this));
			var e = r.stack;
			this.componentDidCatch(r.value, { componentStack: e === null ? "" : e });
		});
	}
	function yg(e, t, n, r, i) {
		if (n.flags |= 32768, typeof r == "object" && r && typeof r.then == "function") {
			if ((t = n.alternate) !== null && fu(t, n, i, !0), (n = yf.current) !== null) {
				switch (n.tag) {
					case 31:
					case 13:
					case 19: return bf === null ? a4() : n.alternate === null && vy === 0 && (vy = 3), n.flags &= -257, n.flags |= 65536, n.lanes = i, r === pd ? n.flags |= 16384 : ((t = n.updateQueue) === null ? n.updateQueue = /* @__PURE__ */ new Set([r]) : t.add(r), w4(e, r, i)), !1;
					case 22: return n.flags |= 65536, r === pd ? n.flags |= 16384 : ((t = n.updateQueue) === null ? (t = {
						transitions: null,
						markerInstances: null,
						retryQueue: /* @__PURE__ */ new Set([r])
					}, n.updateQueue = t) : (n = t.retryQueue) === null ? t.retryQueue = /* @__PURE__ */ new Set([r]) : n.add(r), w4(e, r, i)), !1;
				}
				throw Error(a(435, n.tag));
			}
			return w4(e, r, i), a4(), !1;
		}
		if (H) return (t = yf.current) === null ? (r !== wl && (t = Error(a(423), { cause: r }), iu(al(t, n))), e = e.current.alternate, e.flags |= 65536, i &= -i, e.lanes |= i, r = al(r, n), i = gg(e.stateNode, r, i), cf(e, i), vy !== 4 && (vy = 2)) : (!(t.flags & 65536) && (t.flags |= 256), t.flags |= 65536, t.lanes = i, r !== wl && (e = Error(a(422), { cause: r }), iu(al(e, n)))), !1;
		var o = Error(a(520), { cause: r });
		if (o = al(o, n), wy === null ? wy = [o] : wy.push(o), vy !== 4 && (vy = 2), t === null) return !0;
		r = al(r, n), n = t;
		do {
			switch (n.tag) {
				case 3: return n.flags |= 65536, e = i & -i, n.lanes |= e, e = gg(n.stateNode, r, e), cf(n, e), !1;
				case 1:
					if (t = n.type, o = n.stateNode, !(n.flags & 128) && (typeof t.getDerivedStateFromError == "function" || o !== null && typeof o.componentDidCatch == "function" && (i2 === null || !i2.has(o)))) return n.flags |= 65536, i &= -i, n.lanes |= i, i = _g(i), vg(i, e, n, r), cf(n, i), !1;
					break;
				case 22: if (n.memoizedState !== null) return n.flags |= 65536, !1;
			}
			n = n.return;
		} while (n !== null);
		return !1;
	}
	var bg = Error(a(461)), xg = !1;
	function Sg(e, t, n, r) {
		t.child = e === null ? ef(t, null, n, r) : Ed(t, e.child, n, r);
	}
	function Cg(e, t, n, r, i) {
		n = n.render;
		var a = t.ref;
		if ("ref" in r) {
			var o = {};
			for (var s in r) s !== "ref" && (o[s] = r[s]);
		} else o = r;
		return mu(t), r = mp(e, t, n, o, a, i), s = vp(), e !== null && !xg ? (yp(e, t, i), C_(e, t, i)) : (H && s && _l(t), t.flags |= 1, Sg(e, t, r, i), t.child);
	}
	function wg(e, t, n, r, i) {
		if (e === null) {
			var a = n.type;
			return typeof a == "function" && !Cc(a) && a.defaultProps === void 0 && n.compare === null ? (t.tag = 15, t.type = a, Tg(e, t, a, r, i)) : (e = Ec(n.type, null, r, t, t.mode, i), e.ref = t.ref, e.return = t, t.child = e);
		}
		if (a = e.child, !w_(e, i)) {
			var o = a.memoizedProps;
			if (n = n.compare, n = n === null ? as : n, n(o, r) && e.ref === t.ref) return C_(e, t, i);
		}
		return t.flags |= 1, e = wc(a, r), e.ref = t.ref, e.return = t, t.child = e;
	}
	function Tg(e, t, n, r, i) {
		if (e !== null) {
			var a = e.memoizedProps;
			if (as(a, r) && e.ref === t.ref) {
				if (xg = !1, t.pendingProps = r = a, w_(e, i)) e.flags & 131072 && (xg = !0);
				else return t.lanes = e.lanes, C_(e, t, i);
			}
		}
		return o_(e, t, n, r, i);
	}
	function Eg(e, t, n, r) {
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
				return t_(e, t, a, n, r);
			}
			if (n & 536870912) t.memoizedState = {
				baseLanes: 0,
				cachePool: null
			}, e !== null && cd(t, a === null ? null : a.cachePool), a === null ? _f() : gf(t, a), Cf(t);
			else return r = t.lanes = 536870912, t_(e, t, a === null ? n : a.baseLanes | n, n, r);
		} else a === null ? (e !== null && cd(t, null), _f(), wf()) : (cd(t, a.cachePool), gf(t, a), wf(), t.memoizedState = null);
		return Sg(e, t, i, n), t.child;
	}
	function e_(e, t) {
		return e !== null && e.tag === 22 || t.stateNode !== null || (t.stateNode = {
			_visibility: 1,
			_pendingMarkers: null,
			_retryCache: null,
			_transitions: null
		}), t.sibling;
	}
	function t_(e, t, n, r, i) {
		var a = sd();
		return a = a === null ? null : {
			parent: xu._currentValue,
			pool: a
		}, t.memoizedState = {
			baseLanes: n,
			cachePool: a
		}, e !== null && cd(t, null), _f(), Cf(t), e !== null && fu(e, t, r, !0), t.childLanes = i, null;
	}
	function n_(e, t) {
		return t = h_({
			mode: t.mode,
			children: t.children
		}, e.mode), t.ref = e.ref, e.child = t, t.return = e, t;
	}
	function r_(e, t, n) {
		return Ed(t, e.child, null, n), e = n_(t, t.pendingProps), e.flags |= 2, Tf(t), t.memoizedState = null, e;
	}
	function i_(e, t, n) {
		var r = t.pendingProps, i = !!(t.flags & 128);
		if (t.flags &= -129, e === null) {
			if (H) {
				if (r.mode === "hidden") return e = n_(t, r), t.lanes = 536870912, e.memoizedState = {
					baseLanes: 0,
					cachePool: null
				}, e_(null, e);
				if (Sf(t), (e = xl) ? (e = s8(e, Cl), (e = e !== null && e.data === "&" ? e : null) !== null && (t.memoizedState = {
					dehydrated: e,
					treeContext: fl === null ? null : {
						id: pl,
						overflow: ml
					},
					retryLane: 536870912,
					hydrationErrors: null
				}, n = nl(e), n.return = t, t.child = n, bl = t, xl = null)) : e = null, e === null) throw Tl(t);
				return t.lanes = 536870912, null;
			}
			return n_(t, r);
		}
		var o = e.memoizedState;
		if (o !== null) {
			var s = o.dehydrated;
			if (Sf(t), i) {
				if (t.flags & 256) t.flags &= -257, t = r_(e, t, n);
				else if (t.memoizedState !== null) t.child = e.child, t.flags |= 128, t = null;
				else throw Error(a(558));
			} else if (xg || fu(e, t, n, !1), i = (n & e.childLanes) !== 0, xg || i) {
				if (mf.current === null) {
					if ((r = q) !== null && (s = un(r, n)) !== 0 && s !== o.retryLane) throw o.retryLane = s, _c(e, s), b2(r, e, s), bg;
					a4();
				}
				t = r_(e, t, n);
			} else e = o.treeContext, xl = d8(s.nextSibling), bl = t, H = !0, Sl = null, Cl = !1, e !== null && yl(t, e), t = n_(t, r), t.flags |= 0x8001000;
			return t;
		}
		return e = wc(e.child, {
			mode: r.mode,
			children: r.children
		}), e.ref = t.ref, t.child = e, e.return = t, e;
	}
	function a_(e, t) {
		var n = t.ref;
		if (n === null) e !== null && e.ref !== null && (t.flags |= 4194816);
		else {
			if (typeof n != "function" && typeof n != "object") throw Error(a(284));
			(e === null || e.ref !== n) && (t.flags |= 4194816);
		}
	}
	function o_(e, t, n, r, i) {
		return mu(t), n = mp(e, t, n, r, void 0, i), r = vp(), e !== null && !xg ? (yp(e, t, i), C_(e, t, i)) : (H && r && _l(t), t.flags |= 1, Sg(e, t, n, i), t.child);
	}
	function s_(e, t, n, r, i, a) {
		return mu(t), t.updateQueue = null, n = gp(t, r, n, i), hp(e), r = vp(), e !== null && !xg ? (yp(e, t, a), C_(e, t, a)) : (H && r && _l(t), t.flags |= 1, Sg(e, t, n, a), t.child);
	}
	function c_(e, t, n, r, i) {
		if (mu(t), t.stateNode === null) {
			var a = bc, o = n.contextType;
			typeof o == "object" && o && (a = hu(o)), a = new n(r, a), t.memoizedState = a.state !== null && a.state !== void 0 ? a.state : null, a.updater = sg, t.stateNode = a, a._reactInternals = t, a = t.stateNode, a.props = r, a.state = t.memoizedState, a.refs = {}, nf(t), o = n.contextType, a.context = typeof o == "object" && o ? hu(o) : bc, a.state = t.memoizedState, typeof (o = n.getDerivedStateFromProps) == "function" && (og(t, n, o, r), a.state = t.memoizedState), typeof n.getDerivedStateFromProps == "function" || typeof a.getSnapshotBeforeUpdate == "function" || typeof a.UNSAFE_componentWillMount != "function" && typeof a.componentWillMount != "function" || (o = a.state, typeof a.componentWillMount == "function" && a.componentWillMount(), typeof a.UNSAFE_componentWillMount == "function" && a.UNSAFE_componentWillMount(), o !== a.state && sg.enqueueReplaceState(a, a.state, null), df(t, r, a, i), uf(), a.state = t.memoizedState), typeof a.componentDidMount == "function" && (t.flags |= 4194308), r = !0;
		} else if (e === null) {
			a = t.stateNode;
			var s = t.memoizedProps, c = ug(n, s);
			a.props = c;
			var l = a.context, u = n.contextType;
			o = bc, typeof u == "object" && u && (o = hu(u));
			var d = n.getDerivedStateFromProps;
			u = typeof d == "function" || typeof a.getSnapshotBeforeUpdate == "function", s = t.pendingProps !== s, u || typeof a.UNSAFE_componentWillReceiveProps != "function" && typeof a.componentWillReceiveProps != "function" || (s || l !== o) && lg(t, a, r, o), tf = !1;
			var f = t.memoizedState;
			a.state = f, df(t, r, a, i), uf(), l = t.memoizedState, s || f !== l || tf ? (typeof d == "function" && (og(t, n, d, r), l = t.memoizedState), (c = tf || cg(t, n, c, r, f, l, o)) ? (u || typeof a.UNSAFE_componentWillMount != "function" && typeof a.componentWillMount != "function" || (typeof a.componentWillMount == "function" && a.componentWillMount(), typeof a.UNSAFE_componentWillMount == "function" && a.UNSAFE_componentWillMount()), typeof a.componentDidMount == "function" && (t.flags |= 4194308)) : (typeof a.componentDidMount == "function" && (t.flags |= 4194308), t.memoizedProps = r, t.memoizedState = l), a.props = r, a.state = l, a.context = o, r = c) : (typeof a.componentDidMount == "function" && (t.flags |= 4194308), r = !1);
		} else {
			a = t.stateNode, rf(e, t), o = t.memoizedProps, u = ug(n, o), a.props = u, d = t.pendingProps, f = a.context, l = n.contextType, c = bc, typeof l == "object" && l && (c = hu(l)), s = n.getDerivedStateFromProps, (l = typeof s == "function" || typeof a.getSnapshotBeforeUpdate == "function") || typeof a.UNSAFE_componentWillReceiveProps != "function" && typeof a.componentWillReceiveProps != "function" || (o !== d || f !== c) && lg(t, a, r, c), tf = !1, f = t.memoizedState, a.state = f, df(t, r, a, i), uf();
			var p = t.memoizedState;
			o !== d || f !== p || tf || e !== null && e.dependencies !== null && pu(e.dependencies) ? (typeof s == "function" && (og(t, n, s, r), p = t.memoizedState), (u = tf || cg(t, n, u, r, f, p, c) || e !== null && e.dependencies !== null && pu(e.dependencies)) ? (l || typeof a.UNSAFE_componentWillUpdate != "function" && typeof a.componentWillUpdate != "function" || (typeof a.componentWillUpdate == "function" && a.componentWillUpdate(r, p, c), typeof a.UNSAFE_componentWillUpdate == "function" && a.UNSAFE_componentWillUpdate(r, p, c)), typeof a.componentDidUpdate == "function" && (t.flags |= 4), typeof a.getSnapshotBeforeUpdate == "function" && (t.flags |= 1024)) : (typeof a.componentDidUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 4), typeof a.getSnapshotBeforeUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 1024), t.memoizedProps = r, t.memoizedState = p), a.props = r, a.state = p, a.context = c, r = u) : (typeof a.componentDidUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 4), typeof a.getSnapshotBeforeUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 1024), r = !1);
		}
		return a = r, a_(e, t), r = !!(t.flags & 128), a || r ? (a = t.stateNode, n = r && typeof n.getDerivedStateFromError != "function" ? null : a.render(), t.flags |= 1, e !== null && r ? (t.child = Ed(t, e.child, null, i), t.child = Ed(t, null, n, i)) : Sg(e, t, n, i), t.memoizedState = a.state, e = t.child) : e = C_(e, t, i), e;
	}
	function l_(e, t, n, r) {
		return nu(), t.flags |= 256, Sg(e, t, n, r), t.child;
	}
	var u_ = {
		dehydrated: null,
		treeContext: null,
		retryLane: 0,
		hydrationErrors: null
	};
	function d_(e) {
		return {
			baseLanes: e,
			cachePool: ld()
		};
	}
	function f_(e, t, n) {
		return e = e === null ? 0 : e.childLanes & ~n, t && (e |= Sy), e;
	}
	function p_(e, t, n) {
		var r = t.pendingProps, i = !1, o = !!(t.flags & 128), s;
		if ((s = o) || (s = e !== null && e.memoizedState === null ? !1 : !!(Ef.current & 2)), s && (i = !0, t.flags &= -129), s = !!(t.flags & 32), t.flags &= -33, e === null) {
			if (H) {
				if (i ? xf(t) : wf(), (e = xl) ? (e = s8(e, Cl), (e = e !== null && e.data !== "&" ? e : null) !== null && (t.memoizedState = {
					dehydrated: e,
					treeContext: fl === null ? null : {
						id: pl,
						overflow: ml
					},
					retryLane: 536870912,
					hydrationErrors: null
				}, n = nl(e), n.return = t, t.child = n, bl = t, xl = null)) : e = null, e === null) throw Tl(t);
				return t.lanes = l8(e) ? 32 : 536870912, null;
			}
			return o = r.children, r = r.fallback, i ? (wf(), i = t.mode, o = h_({
				mode: "hidden",
				children: o
			}, i), r = el(r, i, n, null), o.return = t, r.return = t, o.sibling = r, t.child = o, r = t.child, r.memoizedState = d_(n), r.childLanes = f_(e, s, n), t.memoizedState = u_, e_(null, r)) : (xf(t), m_(t, o));
		}
		var c = e.memoizedState;
		if (c !== null) {
			var l = c.dehydrated;
			if (l !== null) return function(e, t, n, r, i, o, s, c) {
				if (n) return t.flags & 256 ? (xf(t), t.flags &= -257, g_(e, t, c)) : t.memoizedState === null ? (wf(), o = i.fallback, s = t.mode, i = h_({
					mode: "visible",
					children: i.children
				}, s), o = el(o, s, c, null), o.flags |= 2, i.return = t, o.return = t, i.sibling = o, t.child = i, Ed(t, e.child, null, c), i = t.child, i.memoizedState = d_(c), i.childLanes = f_(e, r, c), t.memoizedState = u_, e_(null, i)) : (wf(), t.child = e.child, t.flags |= 128, null);
				if (xf(t), l8(o)) {
					if (r = o.nextSibling && o.nextSibling.dataset) var l = r.dgst;
					return (r = l) !== "" && (i = Error(a(419)), i.stack = "", i.digest = r, iu({
						value: i,
						source: null,
						stack: null
					})), g_(e, t, c);
				}
				if (xg || fu(e, t, c, !1), r = (c & e.childLanes) !== 0, xg || r) {
					if (mf.current !== null) return g_(e, t, c);
					if ((r = q) !== null && (i = un(r, c)) !== 0 && i !== s.retryLane) throw s.retryLane = i, _c(e, i), b2(r, e, i), bg;
					return c8(o) || a4(), g_(e, t, c);
				}
				return c8(o) ? (t.flags |= 192, t.child = e.child, null) : (e = s.treeContext, xl = d8(o.nextSibling), bl = t, H = !0, Sl = null, Cl = !1, e !== null && yl(t, e), t = m_(t, i.children), t.flags |= 0x8001000, t);
			}(e, t, o, s, r, l, c, n);
		}
		return i ? (wf(), i = r.fallback, o = t.mode, c = e.child, l = c.sibling, r = wc(c, {
			mode: "hidden",
			children: r.children
		}), r.subtreeFlags = c.subtreeFlags & 0x47f00000, l === null ? (i = el(i, o, n, null), i.flags |= 2) : i = wc(l, i), i.return = t, r.return = t, r.sibling = i, t.child = r, e_(null, r), r = t.child, (i = e.child.memoizedState) === null ? i = d_(n) : ((o = i.cachePool) === null ? o = ld() : (c = xu._currentValue, o = o.parent === c ? o : {
			parent: c,
			pool: c
		}), i = {
			baseLanes: i.baseLanes | n,
			cachePool: o
		}), r.memoizedState = i, r.childLanes = f_(e, s, n), t.memoizedState = u_, e_(e.child, r)) : (xf(t), n = e.child, e = n.sibling, n = wc(n, {
			mode: "visible",
			children: r.children
		}), n.return = t, n.sibling = null, e !== null && ((s = t.deletions) === null ? (t.deletions = [e], t.flags |= 16) : s.push(e)), t.child = n, t.memoizedState = null, n);
	}
	function m_(e, t) {
		return t = h_({
			mode: "visible",
			children: t
		}, e.mode), t.return = e, e.child = t;
	}
	function h_(e, t) {
		return e = Sc(22, e, null, t), e.lanes = 0, e;
	}
	function g_(e, t, n) {
		return Ed(t, e.child, null, n), e = m_(t, t.pendingProps.children), e.flags |= 2, t.memoizedState = null, e;
	}
	function __(e, t, n) {
		e.lanes |= t;
		var r = e.alternate;
		r !== null && (r.lanes |= t), uu(e.return, t, n);
	}
	function v_(e) {
		for (var t = null; e !== null;) {
			var n = e.alternate;
			n !== null && np(n) === null && (t = e), e = e.sibling;
		}
		return t;
	}
	function y_(e, t, n, r, i, a) {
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
	function b_(e) {
		var t = e.child;
		for (e.child = null; t !== null;) {
			var n = t.sibling;
			t.sibling = e.child, e.child = t, t = n;
		}
	}
	function x_(e, t, n) {
		var r = t.pendingProps, i = r.revealOrder, a = r.tail;
		r = r.children;
		var o = Ef.current;
		if (t.flags & 128) return ep(t, o), null;
		var s = !!(o & 2);
		if (s ? (o = o & 1 | 2, t.flags |= 128) : o &= 1, ep(t, o), i === "backwards" && e !== null ? (b_(e), Sg(e, t, r, n), b_(e)) : Sg(e, t, r, n), r = H ? ll : 0, !s && e !== null && e.flags & 128) e: for (e = t.child; e !== null;) {
			if (e.tag === 13) e.memoizedState !== null && __(e, n, t);
			else if (e.tag === 19) __(e, n, t);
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
				(n = v_(t.child)) === null ? (i = t.child, t.child = null) : (i = n.sibling, n.sibling = null, b_(t)), y_(t, !0, i, null, a, r);
				break;
			case "unstable_legacy-backwards":
				for (n = null, i = t.child, t.child = null; i !== null;) {
					if ((e = i.alternate) !== null && np(e) === null) {
						t.child = i;
						break;
					}
					e = i.sibling, i.sibling = n, n = i, i = e;
				}
				y_(t, !0, n, null, a, r);
				break;
			case "together":
				y_(t, !1, null, null, void 0, r);
				break;
			case "independent":
				t.memoizedState = null;
				break;
			default: (n = v_(t.child)) === null ? (i = t.child, t.child = null) : (i = n.sibling, n.sibling = null), y_(t, !1, i, n, a, r);
		}
		return t.child;
	}
	function S_(e, t, n) {
		var r = t.pendingProps;
		return cu(t, t.type, r.value), Sg(e, t, r.children, n), t.child;
	}
	function C_(e, t, n) {
		if (e !== null && (t.dependencies = e.dependencies), yy |= t.lanes, (n & t.childLanes) === 0) {
			if (e !== null) {
				if (fu(e, t, n, !1), (n & t.childLanes) === 0) return null;
			} else return null;
		}
		if (e !== null && t.child !== e.child) throw Error(a(153));
		if (t.child !== null) {
			for (e = t.child, n = wc(e, e.pendingProps), t.child = n, n.return = t; e.sibling !== null;) e = e.sibling, n = n.sibling = wc(e, e.pendingProps), n.return = t;
			n.sibling = null;
		}
		return t.child;
	}
	function w_(e, t) {
		return (e.lanes & t) !== 0 || !!((e = e.dependencies) !== null && pu(e));
	}
	function T_(e, t, n) {
		if (e !== null) {
			if (e.memoizedProps !== t.pendingProps) xg = !0;
			else {
				if (!w_(e, n) && !(t.flags & 128)) return xg = !1, function(e, t, n) {
					switch (t.tag) {
						case 3:
							Ce(t, t.stateNode.containerInfo), cu(t, xu, e.memoizedState.cache), nu();
							break;
						case 27:
						case 5:
							Te(t);
							break;
						case 4:
							Ce(t, t.stateNode.containerInfo);
							break;
						case 10:
							cu(t, t.type, t.memoizedProps.value);
							break;
						case 31:
							if (t.memoizedState !== null) return t.flags |= 128, Sf(t), null;
							break;
						case 13:
							var r = t.memoizedState;
							if (r !== null) {
								if (r.dehydrated !== null) return xf(t), t.flags |= 128, null;
								r = fu(e, t, n, !1);
								var i = t.child.childLanes;
								return r || (n & i) !== 0 ? p_(e, t, n) : (xf(t), (e = C_(e, t, n)) === null ? null : e.sibling);
							}
							xf(t);
							break;
						case 19:
							if (t.flags & 128) return x_(e, t, n);
							if (i = !!(e.flags & 128), r = (n & t.childLanes) !== 0, r ||= (fu(e, t, n, !1), (n & t.childLanes) !== 0), i) {
								if (r) return x_(e, t, n);
								t.flags |= 128;
							}
							if ((i = t.memoizedState) !== null && (i.rendering = null, i.tail = null, i.lastEffect = null), ep(t, Ef.current), r) break;
							return null;
						case 22: return t.lanes = 0, Eg(e, t, n, t.pendingProps);
						case 24: cu(t, xu, e.memoizedState.cache);
					}
					return C_(e, t, n);
				}(e, t, n);
				xg = !!(e.flags & 131072);
			}
		} else xg = !1, H && t.flags & 1048576 && gl(t, ll, t.index);
		switch (t.lanes = 0, t.tag) {
			case 16:
				e: {
					var r = t.pendingProps;
					if (e = gd(t.elementType), t.type = e, typeof e == "function") Cc(e) ? (r = ug(e, r), t.tag = 1, t = c_(null, t, e, r, n)) : (t.tag = 0, t = o_(null, t, e, r, n));
					else {
						if (e != null) {
							var i = e.$$typeof;
							if (i === te) {
								t.tag = 11, t = Cg(null, t, e, r, n);
								break e;
							}
							if (i === re) {
								t.tag = 14, t = wg(null, t, e, r, n);
								break e;
							}
							if (i === A) {
								t.tag = 10, t.type = e, t = S_(null, t, n);
								break e;
							}
						}
						throw t = fe(e) || e, Error(a(306, t, ""));
					}
				}
				return t;
			case 0: return o_(e, t, t.type, t.pendingProps, n);
			case 1: return r = t.type, i = ug(r, t.pendingProps), c_(e, t, r, i, n);
			case 3:
				e: {
					if (Ce(t, t.stateNode.containerInfo), e === null) throw Error(a(387));
					r = t.pendingProps;
					var o = t.memoizedState;
					i = o.element, rf(e, t), df(t, r, null, n);
					var s = t.memoizedState;
					if (r = s.cache, cu(t, xu, r), r !== o.cache && du(t, [xu], n, !0), uf(), r = s.element, o.isDehydrated) {
						if (o = {
							element: r,
							isDehydrated: !1,
							cache: s.cache
						}, t.updateQueue.baseState = o, t.memoizedState = o, t.flags & 256) {
							t = l_(e, t, r, n);
							break e;
						}
						if (r !== i) {
							i = al(Error(a(424)), t), iu(i), t = l_(e, t, r, n);
							break e;
						}
						for (e = (e = t.stateNode.containerInfo).nodeType === 9 ? e.body : e.nodeName === "HTML" ? e.ownerDocument.body : e, xl = d8(e.firstChild), bl = t, H = !0, Sl = null, Cl = !0, n = ef(t, null, r, n), t.child = n; n;) n.flags = n.flags & -3 | 0x8001000, n = n.sibling;
					} else {
						if (nu(), r === i) {
							t = C_(e, t, n);
							break e;
						}
						Sg(e, t, r, n);
					}
					t = t.child;
				}
				return t;
			case 26: return a_(e, t), e === null ? (n = w8(t.type, null, t.pendingProps, null)) ? t.memoizedState = n : H || (t.stateNode = v6(t.type, t.pendingProps, xe.current, t)) : t.memoizedState = w8(t.type, e.memoizedProps, t.pendingProps, e.memoizedState), null;
			case 27: return Te(t), e === null && H && (r = t.stateNode = h8(t.type, t.pendingProps, xe.current), bl = t, Cl = !0, i = xl, eb(t.type) ? (f8 = i, xl = d8(r.firstChild)) : xl = i), Sg(e, t, t.pendingProps.children, n), a_(e, t), e === null && (t.flags |= 4194304), t.child;
			case 5: return e === null && H && ((i = r = xl) && ((r = a8(r, t.type, t.pendingProps, Cl)) === null ? i = !1 : (t.stateNode = r, bl = t, xl = d8(r.firstChild), Cl = !1, i = !0)), i || Tl(t)), Te(t), i = t.type, o = t.pendingProps, s = e === null ? null : e.memoizedProps, r = o.children, y6(i, o) ? r = null : s !== null && y6(i, s) && (t.flags |= 32), t.memoizedState !== null && (i = mp(e, t, _p, null, null, n), Cx._currentValue = i), a_(e, t), Sg(e, t, r, n), t.child;
			case 6: return e === null && H && ((e = n = xl) && ((n = o8(n, t.pendingProps, Cl)) === null ? e = !1 : (t.stateNode = n, bl = t, xl = null, e = !0)), e || Tl(t)), null;
			case 13: return p_(e, t, n);
			case 4: return Ce(t, t.stateNode.containerInfo), r = t.pendingProps, e === null ? t.child = Ed(t, null, r, n) : Sg(e, t, r, n), t.child;
			case 11: return Cg(e, t, t.type, t.pendingProps, n);
			case 7: return r = t.pendingProps, a_(e, t), Sg(e, t, r, n), t.child;
			case 8:
			case 12: return Sg(e, t, t.pendingProps.children, n), t.child;
			case 10: return S_(e, t, n);
			case 9: return i = t.type._context, r = t.pendingProps.children, mu(t), i = hu(i), r = r(i), t.flags |= 1, Sg(e, t, r, n), t.child;
			case 14: return wg(e, t, t.type, t.pendingProps, n);
			case 15: return Tg(e, t, t.type, t.pendingProps, n);
			case 19: return x_(e, t, n);
			case 31: return i_(e, t, n);
			case 22: return Eg(e, t, n, t.pendingProps);
			case 24: return mu(t), r = hu(xu), e === null ? ((i = sd()) === null && (i = q, o = Su(), i.pooledCache = o, o.refCount++, o !== null && (i.pooledCacheLanes |= n), i = o), t.memoizedState = {
				parent: r,
				cache: i
			}, nf(t), cu(t, xu, i)) : ((e.lanes & n) !== 0 && (rf(e, t), df(t, null, null, n), uf()), i = e.memoizedState, o = t.memoizedState, i.parent === r ? (r = o.cache, cu(t, xu, r), r !== i.cache && du(t, [xu], n, !0)) : (i = {
				parent: r,
				cache: r
			}, t.memoizedState = i, t.lanes === 0 && (t.memoizedState = t.updateQueue.baseState = i), cu(t, xu, r))), Sg(e, t, t.pendingProps.children, n), t.child;
			case 30: return t.stateNode === null && (t.stateNode = {
				autoName: null,
				paired: null,
				clones: null,
				ref: null
			}), (r = t.pendingProps).name != null && r.name !== "auto" ? t.flags |= e === null ? 18882560 : 18874368 : H && _l(t), e !== null && e.memoizedProps.name !== r.name ? t.flags |= 4194816 : a_(e, t), Sg(e, t, r.children, n), t.child;
			case 29: throw t.pendingProps;
		}
		throw Error(a(156, t.tag));
	}
	function E_(e) {
		e.flags |= 4;
	}
	function e1(e, t, n, r, i) {
		var a;
		if ((a = !!(e.mode & 32)) && (a = n === null ? dx(t, r) : dx(t, r) && (r.src !== n.src || r.srcSet !== n.srcSet)), a) {
			if (e.flags |= 16777216, (i & 335544128) === i) {
				if (e.stateNode.complete) e.flags |= 8192;
				else if (n4()) e.flags |= 8192;
				else throw _d = pd, dd;
			}
		} else e.flags &= -16777217;
	}
	function t1(e, t) {
		if (t.type !== "stylesheet" || t.state.loading & 4) e.flags &= -16777217;
		else if (e.flags |= 16777216, !fx(t)) {
			if (n4()) e.flags |= 8192;
			else throw _d = pd, dd;
		}
	}
	function n1(e, t) {
		t !== null && (e.flags |= 4), e.flags & 16384 && (t = e.tag === 22 ? 536870912 : an(), e.lanes |= t, Cy |= t);
	}
	function r1(e, t) {
		if (!H) switch (e.tailMode) {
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
	function i1(e) {
		var t = e.alternate !== null && e.alternate.child === e.child, n = 0, r = 0;
		if (t) for (var i = e.child; i !== null;) n |= i.lanes | i.childLanes, r |= i.subtreeFlags & 0x47f00000, r |= i.flags & 0x47f00000, i.return = e, i = i.sibling;
		else for (i = e.child; i !== null;) n |= i.lanes | i.childLanes, r |= i.subtreeFlags, r |= i.flags, i.return = e, i = i.sibling;
		return e.subtreeFlags |= r, e.childLanes = n, t;
	}
	function a1(e, t, n) {
		var r = t.pendingProps;
		switch (vl(t), t.tag) {
			case 16:
			case 15:
			case 0:
			case 11:
			case 7:
			case 8:
			case 12:
			case 9:
			case 14:
			case 1: return i1(t), null;
			case 3: return n = t.stateNode, r = null, e !== null && (r = e.memoizedState.cache), t.memoizedState.cache !== r && (t.flags |= 2048), lu(xu), we(), n.pendingContext && (n.context = n.pendingContext, n.pendingContext = null), (e === null || e.child === null) && (tu(t) ? E_(t) : e === null || e.memoizedState.isDehydrated && !(t.flags & 256) || (t.flags |= 1024, ru())), i1(t), null;
			case 26:
				var i = t.type, o = t.memoizedState;
				return e === null ? (E_(t), o === null ? (i1(t), e1(t, i, null, r, n)) : (i1(t), t1(t, o))) : o ? o === e.memoizedState ? (i1(t), t.flags &= -16777217) : (E_(t), i1(t), t1(t, o)) : ((e = e.memoizedProps) !== r && E_(t), i1(t), e1(t, i, e, r, n)), null;
			case 27:
				if (Ee(t), n = xe.current, i = t.type, e !== null && t.stateNode != null) e.memoizedProps !== r && E_(t);
				else {
					if (!r) {
						if (t.stateNode === null) throw Error(a(166));
						return i1(t), t.subtreeFlags &= -33554433, null;
					}
					e = ye.current, tu(t) ? El(t, e) : (e = h8(i, r, n), t.stateNode = e, E_(t));
				}
				return i1(t), t.subtreeFlags &= -33554433, null;
			case 5:
				if (Ee(t), i = t.type, e !== null && t.stateNode != null) e.memoizedProps !== r && E_(t);
				else {
					if (!r) {
						if (t.stateNode === null) throw Error(a(166));
						return i1(t), t.subtreeFlags &= -33554433, null;
					}
					if (o = ye.current, tu(t)) El(t, o);
					else {
						var s = h6(xe.current);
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
						o[gn] = t, o[_n] = r;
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
						switch (t.stateNode = o, l6(o, i, r), i) {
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
						r && E_(t);
					}
				}
				return i1(t), t.subtreeFlags &= -33554433, e1(t, t.type, e === null ? null : e.memoizedProps, t.pendingProps, n), null;
			case 6:
				if (e && t.stateNode != null) e.memoizedProps !== r && E_(t);
				else {
					if (typeof r != "string" && t.stateNode === null) throw Error(a(166));
					if (e = xe.current, tu(t)) {
						if (e = t.stateNode, n = t.memoizedProps, r = null, (i = bl) !== null) switch (i.tag) {
							case 27:
							case 5: r = i.memoizedProps;
						}
						e[gn] = t, (e = !!(e.nodeValue === n || r !== null && !0 === r.suppressHydrationWarning || s6(e.nodeValue, n))) || Tl(t, !0);
					} else e = h6(e).createTextNode(r), e[gn] = t, t.stateNode = e;
				}
				return i1(t), null;
			case 31:
				if (n = t.memoizedState, e === null || e.memoizedState !== null) {
					if (r = tu(t), n !== null) {
						if (e === null) {
							if (!r) throw Error(a(318));
							if (e = t.memoizedState, !(e = e === null ? null : e.dehydrated)) throw Error(a(557));
							e[gn] = t;
						} else nu(), !(t.flags & 128) && (t.memoizedState = null), t.flags |= 4;
						i1(t), e = !1;
					} else n = ru(), e !== null && e.memoizedState !== null && (e.memoizedState.hydrationErrors = n), e = !0;
					if (!e) return t.flags & 256 ? (Tf(t), t) : (Tf(t), null);
					if (t.flags & 128) throw Error(a(558));
				}
				return i1(t), null;
			case 13:
				if (r = t.memoizedState, e === null || e.memoizedState !== null && e.memoizedState.dehydrated !== null) {
					if (i = tu(t), r !== null && r.dehydrated !== null) {
						if (e === null) {
							if (!i) throw Error(a(318));
							if (i = t.memoizedState, !(i = i === null ? null : i.dehydrated)) throw Error(a(317));
							i[gn] = t;
						} else nu(), !(t.flags & 128) && (t.memoizedState = null), t.flags |= 4;
						i1(t), i = !1;
					} else i = ru(), e !== null && e.memoizedState !== null && (e.memoizedState.hydrationErrors = i), i = !0;
					if (!i) return t.flags & 256 ? (Tf(t), t) : (Tf(t), null);
				}
				return Tf(t), t.flags & 128 ? (t.lanes = n, t) : (n = r !== null, e = e !== null && e.memoizedState !== null, n && (r = t.child, i = null, r.alternate !== null && r.alternate.memoizedState !== null && r.alternate.memoizedState.cachePool !== null && (i = r.alternate.memoizedState.cachePool.pool), o = null, r.memoizedState !== null && r.memoizedState.cachePool !== null && (o = r.memoizedState.cachePool.pool), o !== i && (r.flags |= 2048)), n !== e && n && (t.child.flags |= 8192), n1(t, t.updateQueue), i1(t), null);
			case 4: return we(), e === null && w3(t.stateNode.containerInfo), t.flags |= 67108864, i1(t), null;
			case 10: return lu(t.type), i1(t), null;
			case 19:
				if (tp(t), (r = t.memoizedState) === null) return i1(t), null;
				if (i = !!(t.flags & 128), (o = r.rendering) === null) {
					if (i) r1(r, !1);
					else {
						if (vy !== 0 || e !== null && e.flags & 128) for (e = t.child; e !== null;) {
							if ((o = np(e)) !== null) {
								for (t.flags |= 128, r1(r, !1), e = o.updateQueue, t.updateQueue = e, n1(t, e), t.subtreeFlags = 0, e = n, n = t.child; n !== null;) Tc(n, e), n = n.sibling;
								return ep(t, Ef.current & 1 | 2), H && hl(t, r.treeForkCount), t.child;
							}
							e = e.sibling;
						}
						r.tail !== null && dt() > n2 && (t.flags |= 128, i = !0, r1(r, !1), t.lanes = 4194304);
					}
				} else {
					if (!i) {
						if ((e = np(o)) !== null) {
							if (t.flags |= 128, i = !0, e = e.updateQueue, t.updateQueue = e, n1(t, e), r1(r, !0), r.tail === null && r.tailMode !== "collapsed" && r.tailMode !== "visible" && !o.alternate && !H) return i1(t), null;
						} else 2 * dt() - r.renderingStartTime > n2 && n !== 536870912 && (t.flags |= 128, i = !0, r1(r, !1), t.lanes = 4194304);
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
					return r.rendering = e, r.tail = e.sibling, r.renderingStartTime = dt(), e.sibling = null, o = Ef.current, o = i ? o & 1 | 2 : o & 1, r.tailMode === "visible" || r.tailMode === "collapsed" || !n || H ? ep(t, o) : (n = o, F(yf, t), F(Ef, n), bf === null && (bf = t)), H && hl(t, r.treeForkCount), e;
				}
				return i1(t), null;
			case 22:
			case 23: return Tf(t), vf(), r = t.memoizedState !== null, e === null ? r && (t.flags |= 8192) : e.memoizedState !== null !== r && (t.flags |= 8192), r ? n & 536870912 && !(t.flags & 128) && (i1(t), t.subtreeFlags & 6 && (t.flags |= 8192)) : i1(t), (n = t.updateQueue) !== null && n1(t, n.retryQueue), n = null, e !== null && e.memoizedState !== null && e.memoizedState.cachePool !== null && (n = e.memoizedState.cachePool.pool), r = null, t.memoizedState !== null && t.memoizedState.cachePool !== null && (r = t.memoizedState.cachePool.pool), r !== n && (t.flags |= 2048), e !== null && ve(od), null;
			case 24: return n = null, e !== null && (n = e.memoizedState.cache), t.memoizedState.cache !== n && (t.flags |= 2048), lu(xu), i1(t), null;
			case 25: return null;
			case 30: return t.flags |= 33554432, i1(t), null;
		}
		throw Error(a(156, t.tag));
	}
	function o1(e, t) {
		switch (vl(t), t.tag) {
			case 1: return (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 3: return lu(xu), we(), (e = t.flags) & 65536 && !(e & 128) ? (t.flags = e & -65537 | 128, t) : null;
			case 26:
			case 27:
			case 5: return Ee(t), null;
			case 31:
				if (t.memoizedState !== null) {
					if (Tf(t), t.alternate === null) throw Error(a(340));
					nu();
				}
				return (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 13:
				if (Tf(t), (e = t.memoizedState) !== null && e.dehydrated !== null) {
					if (t.alternate === null) throw Error(a(340));
					nu();
				}
				return (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 19: return tp(t), (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, (e = t.memoizedState) !== null && (e.rendering = null, e.tail = null), t.flags |= 4, t) : null;
			case 4: return we(), null;
			case 10: return lu(t.type), null;
			case 22:
			case 23: return Tf(t), vf(), e !== null && ve(od), (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 24: return lu(xu), null;
			default: return null;
		}
	}
	function s1(e, t) {
		switch (vl(t), t.tag) {
			case 3:
				lu(xu), we();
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
				t.memoizedState !== null && Tf(t);
				break;
			case 13:
				Tf(t);
				break;
			case 19:
				tp(t);
				break;
			case 10:
				lu(t.type);
				break;
			case 22:
			case 23:
				Tf(t), vf(), e !== null && ve(od);
				break;
			case 24: lu(xu);
		}
	}
	function c1(e, t) {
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
	function l1(e, t, n) {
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
	function u1(e) {
		var t = e.updateQueue;
		if (t !== null) {
			var n = e.stateNode;
			try {
				pf(t, n);
			} catch (t) {
				Z(e, e.return, t);
			}
		}
	}
	function d1(e, t, n) {
		n.props = ug(e.type, e.memoizedProps), n.state = e.memoizedState;
		try {
			n.componentWillUnmount();
		} catch (n) {
			Z(e, t, n);
		}
	}
	function f1(e, t) {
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
						var i = e.stateNode, a = sc(e.memoizedProps, i);
						(i.ref === null || i.ref.name !== a) && (i.ref = db(a)), r = i.ref;
						break;
					case 7:
						if (e.stateNode === null) {
							var o = new fb(e);
							d(e.child, !1, e8, o, void 0, void 0), e.stateNode = o;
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
	function p1(e, t) {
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
	function m1(e, t) {
		if ((e.tag === 5 || e.tag === 27 || e.tag === 6) && e.alternate === null && t !== null) for (var n = 0; n < t.length; n++) n8(e.stateNode, t[n]);
	}
	function h1(e) {
		for (var t = e.return; t !== null && (v1(t) && n8(e.stateNode, t.stateNode), !_1(t));) t = t.return;
	}
	function g1(e) {
		for (var t = e.return; t !== null && (v1(t) && r8(e.stateNode, t.stateNode), !_1(t));) t = t.return;
	}
	function _1(e) {
		return e.tag === 5 || e.tag === 3 || e.tag === 27;
	}
	function v1(e) {
		return e && e.tag === 7 && e.stateNode !== null;
	}
	function y1(e) {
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
	function b1(e, t, n) {
		try {
			var r = e.stateNode;
			d6(r, e.type, n, t), r[_n] = t;
		} catch (t) {
			Z(e, e.return, t);
		}
	}
	function x1(e) {
		return e.tag === 5 || e.tag === 3 || e.tag === 26 || e.tag === 27 && eb(e.type) || e.tag === 4;
	}
	function S1(e) {
		e: for (;;) {
			for (; e.sibling === null;) {
				if (e.return === null || x1(e.return)) return null;
				e = e.return;
			}
			for (e.sibling.return = e.return, e = e.sibling; e.tag !== 5 && e.tag !== 6 && e.tag !== 18;) {
				if (e.tag === 27 && eb(e.type) || e.flags & 2 || e.child === null || e.tag === 4) continue e;
				e.child.return = e, e = e.child;
			}
			if (!(e.flags & 2)) return e.stateNode;
		}
	}
	function C1(e, t, n, r) {
		var i = e.tag;
		if (i === 5 || i === 6) i = e.stateNode, t ? (n.nodeType === 9 ? n.body : n.nodeName === "HTML" ? n.ownerDocument.body : n).insertBefore(i, t) : ((t = n.nodeType === 9 ? n.body : n.nodeName === "HTML" ? n.ownerDocument.body : n).appendChild(i), (n = n._reactRootContainer) != null || t.onclick !== null || (t.onclick = ui)), m1(e, r), V = !0;
		else if (i !== 4 && (i === 27 && (m1(e, r), r = null, eb(e.type) && (n = e.stateNode, t = null)), (e = e.child) !== null)) for (C1(e, t, n, r), e = e.sibling; e !== null;) C1(e, t, n, r), e = e.sibling;
	}
	function w1(e, t, n, r) {
		var i = e.tag;
		if (i === 5 || i === 6) i = e.stateNode, t ? n.insertBefore(i, t) : n.appendChild(i), m1(e, r), V = !0;
		else if (i !== 4 && (i === 27 && (m1(e, r), r = null, eb(e.type) && (n = e.stateNode)), (e = e.child) !== null)) for (w1(e, t, n, r), e = e.sibling; e !== null;) w1(e, t, n, r), e = e.sibling;
	}
	function T1(e) {
		var t = e.stateNode, n = e.memoizedProps;
		try {
			for (var r = e.type, i = t.attributes; i.length;) t.removeAttributeNode(i[0]);
			l6(t, r, n), t[gn] = e, t[_n] = n;
		} catch (t) {
			Z(e, e.return, t);
		}
	}
	var E1 = !1, e0 = null;
	function t0(e) {
		(e.tag === 30 || e.subtreeFlags & 33554432) && (E1 = !0);
	}
	var n0 = null;
	function r0() {
		var e = n0;
		return n0 = null, e;
	}
	var i0 = 0;
	function a0(e, t, n, r, i) {
		return i0 = 0, o0(e.child, t, n, r, i);
	}
	function o0(e, t, n, r, i) {
		for (var a = !1; e !== null;) {
			if (e.tag === 5) {
				var o = e.stateNode;
				if (r !== null) {
					var s = ob(o);
					r.push(s), s.view && (a = !0);
				} else a || ob(o).view && (a = !0);
				E1 = !0, rb(o, i0 === 0 ? t : t + "_" + i0, n), i0++;
			} else e.tag === 22 && e.memoizedState !== null || e.tag === 30 && i || o0(e.child, t, n, r, i) && (a = !0);
			e = e.sibling;
		}
		return a;
	}
	function s0(e, t) {
		for (; e !== null;) e.tag === 5 ? ib(e.stateNode, e.memoizedProps) : e.tag === 22 && e.memoizedState !== null || e.tag === 30 && t || s0(e.child, t), e = e.sibling;
	}
	function c0(e) {
		if (e.subtreeFlags & 18874368) for (e = e.child; e !== null;) {
			if ((e.tag !== 22 || e.memoizedState === null) && (c0(e), e.tag === 30 && e.flags & 18874368 && e.stateNode.paired)) {
				var t = e.memoizedProps;
				if (t.name == null || t.name === "auto") throw Error(a(544));
				var n = t.name;
				(t = lc(t.default, t.share)) !== "none" && (a0(e, n, t, null, !1) || s0(e.child, !1));
			}
			e = e.sibling;
		}
	}
	function l0(e, t) {
		if (e.tag === 30) {
			var n = e.stateNode, r = e.memoizedProps, i = sc(r, n), a = lc(r.default, n.paired ? r.share : r.enter);
			a === "none" ? c0(e) : a0(e, i, a, null, !1) ? (c0(e), n.paired || t || y2(e, r.onEnter)) : s0(e.child, !1);
		} else if (e.subtreeFlags & 33554432) for (e = e.child; e !== null;) l0(e, t), e = e.sibling;
		else c0(e);
	}
	function u0(e) {
		if (e0 !== null && e0.size !== 0) {
			var t = e0;
			if (e.subtreeFlags & 18874368) for (e = e.child; e !== null;) {
				if (e.tag !== 22 || e.memoizedState === null) {
					if (e.tag === 30 && e.flags & 18874368) {
						var n = e.memoizedProps, r = n.name;
						if (r != null && r !== "auto") {
							var i = t.get(r);
							if (i !== void 0) {
								var a = lc(n.default, n.share);
								if (a !== "none" && (a0(e, r, a, null, !1) ? (a = e.stateNode, i.paired = a, a.paired = i, y2(e, n.onShare)) : s0(e.child, !1)), t.delete(r), t.size === 0) break;
							}
						}
					}
					u0(e);
				}
				e = e.sibling;
			}
		}
	}
	function d0(e) {
		if (e.tag === 30) {
			var t = e.memoizedProps, n = sc(t, e.stateNode), r = e0 === null ? void 0 : e0.get(n), i = lc(t.default, r === void 0 ? t.exit : t.share);
			i !== "none" && (a0(e, n, i, null, !1) ? r === void 0 ? y2(e, t.onExit) : (i = e.stateNode, r.paired = i, i.paired = r, e0.delete(n), y2(e, t.onShare)) : s0(e.child, !1)), e0 !== null && u0(e);
		} else if (e.subtreeFlags & 33554432) for (e = e.child; e !== null;) d0(e), e = e.sibling;
		else e0 !== null && u0(e);
	}
	function f0(e) {
		for (e = e.child; e !== null;) {
			if (e.tag === 30) {
				var t = e.memoizedProps, n = sc(t, e.stateNode);
				t = lc(t.default, t.update), e.flags &= -5, t !== "none" && a0(e, n, t, e.memoizedState = [], !1);
			} else e.subtreeFlags & 33554432 && f0(e);
			e = e.sibling;
		}
	}
	function p0(e) {
		if (e.subtreeFlags & 18874368) for (e = e.child; e !== null;) {
			if (e.tag !== 22 || e.memoizedState === null) {
				if (e.tag === 30 && e.flags & 18874368) {
					var t = e.stateNode;
					t.paired !== null && (t.paired = null, s0(e.child, !1));
				}
				p0(e);
			}
			e = e.sibling;
		}
	}
	function m0(e) {
		if (e.tag === 30) e.stateNode.paired = null, s0(e.child, !1), p0(e);
		else if (e.subtreeFlags & 33554432) for (e = e.child; e !== null;) m0(e), e = e.sibling;
		else p0(e);
	}
	function h0(e) {
		for (e = e.child; e !== null;) e.tag === 30 ? s0(e.child, !1) : e.subtreeFlags & 33554432 && h0(e), e = e.sibling;
	}
	function g0(e, t, n, r, i, a, o) {
		for (var s = !1; t !== null;) {
			if (t.tag === 5) {
				var c = t.stateNode;
				if (a !== null && i0 < a.length) {
					var l = a[i0], u = ob(c);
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
				e.flags & 4 && rb(c, i0 === 0 ? n : n + "_" + i0, i), s && e.flags & 4 || (n0 === null && (n0 = []), n0.push(c, i0 === 0 ? r : r + "_" + i0, t.memoizedProps)), i0++;
			} else (t.tag !== 22 || t.memoizedState === null) && (t.tag === 30 && o ? e.flags |= t.flags & 32 : g0(e, t.child, n, r, i, a, o) && (s = !0));
			t = t.sibling;
		}
		return s;
	}
	function _0(e, t) {
		for (e = e.child; e !== null;) {
			if (e.tag === 30) {
				var n = e.memoizedProps, r = e.stateNode, i = sc(n, r), a = lc(n.default, n.update);
				if (t) {
					r = r.clones;
					var o = r === null ? null : r.map(sb);
				} else o = e.memoizedState, e.memoizedState = null;
				r = e;
				var s = e.child;
				i0 = 0, i = g0(r, s, i, i, a, o, !1), e.flags & 4 && i && (t || y2(e, n.onUpdate));
			} else e.subtreeFlags & 33554432 && _0(e, t);
			e = e.sibling;
		}
	}
	var v0 = !1, G = !1, y0 = !1, b0 = !1, x0 = typeof WeakSet == "function" ? WeakSet : Set, S0 = null, C0 = !1, w0 = !1, T0 = !1, E0 = !1;
	function ev(e, t, n) {
		if (e = e.containerInfo, p6 = r5, e = us(e), ds(e)) {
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
		for (m6 = {
			focusedElem: e,
			selectionRange: r
		}, r5 = !1, n = (n & 335544064) === n, S0 = t, t = n ? 9270 : 1024; S0 !== null;) {
			if (e = S0, n && (r = e.deletions) !== null) for (a = 0; a < r.length; a++) n && d0(r[a]);
			if (e.alternate === null && e.flags & 2) n && t0(e), tv(n);
			else {
				if (e.tag === 22) {
					if (r = e.alternate, e.memoizedState !== null) {
						r !== null && r.memoizedState === null && n && d0(r), tv(n);
						continue;
					}
					if (r !== null && r.memoizedState !== null) {
						n && t0(e), tv(n);
						continue;
					}
				}
				r = e.child, (e.subtreeFlags & t) !== 0 && r !== null ? (r.return = e, S0 = r) : (n && f0(e), tv(n));
			}
		}
		e0 = null;
	}
	function tv(e) {
		for (; S0 !== null;) {
			var t = S0, n = e, r = t.alternate, i = t.flags;
			switch (t.tag) {
				case 0:
				case 11:
				case 15: break;
				case 1:
					if (i & 1024 && r !== null) {
						n = void 0, i = r.memoizedProps, r = r.memoizedState;
						var o = t.stateNode;
						try {
							var s = ug(t.type, i);
							n = o.getSnapshotBeforeUpdate(s, r), o.__reactInternalSnapshotBeforeUpdate = n;
						} catch (e) {
							Z(t, t.return, e);
						}
					}
					break;
				case 3:
					if (i & 1024) {
						if (r = t.stateNode.containerInfo, (n = r.nodeType) === 9) i8(r);
						else if (n === 1) switch (r.nodeName) {
							case "HEAD":
							case "HTML":
							case "BODY":
								i8(r);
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
					n && r !== null && (n = sc(r.memoizedProps, r.stateNode), i = t.memoizedProps, (i = lc(i.default, i.update)) !== "none" && a0(r, n, i, r.memoizedState = [], !0));
					break;
				default: if (i & 1024) throw Error(a(163));
			}
			if ((r = t.sibling) !== null) {
				r.return = t.return, S0 = r;
				break;
			}
			S0 = t.return;
		}
	}
	function nv(e, t, n) {
		var r = n.flags;
		switch (n.tag) {
			case 0:
			case 11:
			case 15:
				xv(e, n), r & 4 && c1(5, n);
				break;
			case 1:
				if (xv(e, n), r & 4) {
					if (e = n.stateNode, t === null) try {
						e.componentDidMount();
					} catch (e) {
						Z(n, n.return, e);
					}
					else {
						var i = ug(n.type, t.memoizedProps);
						t = t.memoizedState;
						try {
							e.componentDidUpdate(i, t, e.__reactInternalSnapshotBeforeUpdate);
						} catch (e) {
							Z(n, n.return, e);
						}
					}
				}
				r & 64 && u1(n), r & 512 && f1(n, n.return);
				break;
			case 3:
				if (xv(e, n), r & 64 && (e = n.updateQueue) !== null) {
					if (t = null, n.child !== null) switch (n.child.tag) {
						case 27:
						case 5:
						case 1: t = n.child.stateNode;
					}
					try {
						pf(e, t);
					} catch (e) {
						Z(n, n.return, e);
					}
				}
				break;
			case 27: t === null && r & 4 && T1(n);
			case 26:
			case 5:
				xv(e, n), t === null && r & 4 && y1(n), r & 512 && f1(n, n.return);
				break;
			case 12:
				xv(e, n);
				break;
			case 31:
				xv(e, n), r & 4 && dv(e, n);
				break;
			case 13:
				xv(e, n), r & 4 && fv(e, n), r & 64 && (e = n.memoizedState) !== null && (e = e.dehydrated) !== null && (n = e3.bind(null, n), u8(e, n));
				break;
			case 22:
				if (!(r = n.memoizedState !== null || v0)) {
					var a = t !== null && t.memoizedState !== null || G;
					t = v0, i = G, v0 = r, (G = a) && !i ? (r = 2, n.subtreeFlags & 8772 && (r |= 1), Cv(e, n, r)) : xv(e, n), v0 = t, G = i;
				}
				break;
			case 30:
				xv(e, n), r & 512 && f1(n, n.return);
				break;
			case 7: r & 512 && f1(n, n.return);
			default: xv(e, n);
		}
	}
	function rv(e, t) {
		for (e = e.child; e !== null;) iv(e, t), e = e.sibling;
	}
	function iv(e, t) {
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
				av(e, t);
				break;
			case 6:
				try {
					e.stateNode.nodeValue = t ? "" : e.memoizedProps, V = !0;
				} catch (t) {
					Z(e, e.return, t);
				}
				break;
			case 18:
				try {
					var s = e.stateNode;
					t ? nb(s, !0) : nb(e.stateNode, !1);
				} catch (t) {
					Z(e, e.return, t);
				}
				break;
			case 22:
			case 23:
				e.memoizedState === null && rv(e, t);
				break;
			default: rv(e, t);
		}
	}
	function av(e, t) {
		if (e.subtreeFlags & 67108864) for (e = e.child; e !== null;) {
			e: {
				var n = e, r = t;
				switch (n.tag) {
					case 4:
						iv(n, r);
						break e;
					case 22:
						n.memoizedState === null && av(n, r);
						break e;
					default: av(n, r);
				}
			}
			e = e.sibling;
		}
	}
	function ov(e) {
		var t = e.alternate;
		t !== null && (e.alternate = null, ov(t)), e.child = null, e.deletions = null, e.sibling = null, e.tag === 5 && (t = e.stateNode) !== null && er(t), e.stateNode = null, e.return = null, e.dependencies = null, e.memoizedProps = null, e.memoizedState = null, e.pendingProps = null, e.stateNode = null, e.updateQueue = null;
	}
	var sv = null, cv = !1;
	function lv(e, t, n) {
		for (n = n.child; n !== null;) uv(e, t, n), n = n.sibling;
	}
	function uv(e, t, n) {
		if (L && typeof L.onCommitFiberUnmount == "function") try {
			L.onCommitFiberUnmount(bt, n);
		} catch {}
		switch (n.tag) {
			case 26:
				G || p1(n, t), lv(e, t, n), n.memoizedState ? n.memoizedState.count-- : n.stateNode && !G && (n = n.stateNode).parentNode.removeChild(n);
				break;
			case 27:
				G || p1(n, t), g1(n);
				var r = sv, i = cv;
				eb(n.type) && (sv = n.stateNode, cv = !1), lv(e, t, n), g8(n.stateNode, n.type, n.memoizedProps), sv = r, cv = i;
				break;
			case 5: G || p1(n, t), g1(n);
			case 6:
				if (n.tag === 6 && g1(n), r = sv, i = cv, sv = null, lv(e, t, n), sv = r, cv = i, sv !== null) {
					if (cv) try {
						(sv.nodeType === 9 ? sv.body : sv.nodeName === "HTML" ? sv.ownerDocument.body : sv).removeChild(n.stateNode), V = !0;
					} catch (e) {
						Z(n, t, e);
					}
					else try {
						sv.removeChild(n.stateNode), V = !0;
					} catch (e) {
						Z(n, t, e);
					}
				}
				break;
			case 18:
				sv !== null && (cv ? (e = sv, tb(e.nodeType === 9 ? e.body : e.nodeName === "HTML" ? e.ownerDocument.body : e, n.stateNode), t7(e)) : tb(sv, n.stateNode));
				break;
			case 4:
				r = sv, i = cv, sv = n.stateNode.containerInfo, cv = !0, lv(e, t, n), sv = r, cv = i;
				break;
			case 0:
			case 11:
			case 14:
			case 15:
				l1(2, n, t), G || l1(4, n, t), lv(e, t, n);
				break;
			case 1:
				G || (p1(n, t), typeof (r = n.stateNode).componentWillUnmount == "function" && d1(n, t, r)), lv(e, t, n);
				break;
			case 21:
				lv(e, t, n);
				break;
			case 22:
				G = (r = G) || n.memoizedState !== null, lv(e, t, n), G = r;
				break;
			case 30:
				p1(n, t), lv(e, t, n);
				break;
			case 7:
				G || p1(n, t), lv(e, t, n);
				break;
			default: lv(e, t, n);
		}
	}
	function dv(e, t) {
		if (t.memoizedState === null && (e = t.alternate) !== null && (e = e.memoizedState) !== null) {
			e = e.dehydrated;
			try {
				t7(e);
			} catch (e) {
				Z(t, t.return, e);
			}
		}
	}
	function fv(e, t) {
		if (t.memoizedState === null && (e = t.alternate) !== null && (e = e.memoizedState) !== null && (e = e.dehydrated) !== null) try {
			t7(e);
		} catch (e) {
			Z(t, t.return, e);
		}
	}
	function pv(e, t) {
		var n = function(e) {
			switch (e.tag) {
				case 31:
				case 13:
				case 19:
					var t = e.stateNode;
					return t === null && (t = e.stateNode = new x0()), t;
				case 22: return e = e.stateNode, (t = e._retryCache) === null && (t = e._retryCache = new x0()), t;
				default: throw Error(a(435, e.tag));
			}
		}(e);
		t.forEach(function(t) {
			if (!n.has(t)) {
				n.add(t);
				var r = t3.bind(null, e, t);
				t.then(r, r);
			}
		});
	}
	function mv(e, t, n) {
		var r = t.deletions;
		if (r !== null) for (var i = 0; i < r.length; i++) {
			var o = r[i], s = e, c = t, l = c;
			e: for (; l !== null;) {
				switch (l.tag) {
					case 27:
						if (eb(l.type)) {
							sv = l.stateNode, cv = !1;
							break e;
						}
						break;
					case 5:
						sv = l.stateNode, cv = !1;
						break e;
					case 3:
					case 4:
						sv = l.stateNode.containerInfo, cv = !0;
						break e;
				}
				l = l.return;
			}
			if (sv === null) throw Error(a(160));
			uv(s, c, o), sv = null, cv = !1, (s = o.alternate) !== null && (s.return = null), o.return = null;
		}
		if (t.subtreeFlags & 13886) for (t = t.child; t !== null;) gv(t, e, n), t = t.sibling;
	}
	var hv = null;
	function gv(e, t, n) {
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
				mv(t, e, n), _v(e), i & 4 && (l1(3, e, e.return), c1(3, e), l1(5, e, e.return));
				break;
			case 1:
				mv(t, e, n), _v(e), i & 512 && (G || r === null || p1(r, r.return)), i & 64 && v0 && (e = e.updateQueue) !== null && (t = e.callbacks) !== null && (n = e.shared.hiddenCallbacks, e.shared.hiddenCallbacks = n === null ? t : n.concat(t));
				break;
			case 26:
				if (o = hv, mv(t, e, n), _v(e), i & 512 && (G || r === null || p1(r, r.return)), i & 4) {
					if (i = r === null ? null : r.memoizedState, n = e.memoizedState, r === null) {
						if (n === null) {
							if (e.stateNode === null) {
								if (v0) e.stateNode = v6(e.type, e.memoizedProps, t.containerInfo, e);
								else {
									e: {
										t = e.type, n = e.memoizedProps, i = o.ownerDocument || o;
										t: switch (t) {
											case "title":
												(!(r = i.getElementsByTagName("title")[0]) || r[wn] || r[gn] || r.namespaceURI === "http://www.w3.org/2000/svg" || r.hasAttribute("itemprop")) && (r = i.createElement(t), i.head.insertBefore(r, i.querySelector("head > title"))), l6(r, t, n), r[gn] = e, B(r), t = r;
												break e;
											case "link":
												if (o = lx("link", "href", i).get(t + (n.href || ""))) {
													for (s = 0; s < o.length; s++) if ((r = o[s]).getAttribute("href") === (n.href == null || n.href === "" ? null : n.href) && r.getAttribute("rel") === (n.rel == null ? null : n.rel) && r.getAttribute("title") === (n.title == null ? null : n.title) && r.getAttribute("crossorigin") === (n.crossOrigin == null ? null : n.crossOrigin)) {
														o.splice(s, 1);
														break t;
													}
												}
												r = i.createElement(t), l6(r, t, n), i.head.appendChild(r);
												break;
											case "meta":
												if (o = lx("meta", "content", i).get(t + (n.content || ""))) {
													for (s = 0; s < o.length; s++) if ((r = o[s]).getAttribute("content") === (n.content == null ? null : "" + n.content) && r.getAttribute("name") === (n.name == null ? null : n.name) && r.getAttribute("property") === (n.property == null ? null : n.property) && r.getAttribute("http-equiv") === (n.httpEquiv == null ? null : n.httpEquiv) && r.getAttribute("charset") === (n.charSet == null ? null : n.charSet)) {
														o.splice(s, 1);
														break t;
													}
												}
												r = i.createElement(t), l6(r, t, n), i.head.appendChild(r);
												break;
											default: throw Error(a(468, t));
										}
										r[gn] = e, B(r), t = r;
									}
									e.stateNode = t;
								}
							} else v0 || ux(o, e.type, e.stateNode);
						} else e.stateNode = ix(o, n, e.memoizedProps);
					} else i === n ? n === null && e.stateNode !== null && b1(e, e.memoizedProps, r.memoizedProps) : (i === null ? (t = r.stateNode) === null || G || t.parentNode.removeChild(t) : i.count--, n === null ? v0 || ux(o, e.type, e.stateNode) : ix(o, n, e.memoizedProps));
				}
				break;
			case 27:
				mv(t, e, n), _v(e), i & 512 && (G || r === null || p1(r, r.return)), r !== null && i & 4 && b1(e, e.memoizedProps, r.memoizedProps);
				break;
			case 5:
				if (o = y0, y0 = !1, mv(t, e, n), y0 = o, _v(e), i & 512 && (G || r === null || p1(r, r.return)), e.flags & 32) {
					t = e.stateNode;
					try {
						ni(t, ""), V = !0;
					} catch (t) {
						Z(e, e.return, t);
					}
				}
				i & 4 && e.stateNode != null && (t = e.memoizedProps, b1(e, t, r === null ? t : r.memoizedProps)), i & 1024 && (b0 = !0);
				break;
			case 6:
				if (mv(t, e, n), _v(e), i & 4) {
					if (e.stateNode === null) throw Error(a(162));
					t = e.memoizedProps, n = e.stateNode;
					try {
						n.nodeValue = t, V = !0;
					} catch (t) {
						Z(e, e.return, t);
					}
				}
				break;
			case 3:
				if (V = !1, cx = null, o = hv, hv = b8(t.containerInfo), mv(t, e, n), hv = o, _v(e), i & 4 && r !== null && r.memoizedState.isDehydrated) try {
					t7(t.containerInfo);
				} catch (t) {
					Z(e, e.return, t);
				}
				b0 && (b0 = !1, vv(e)), V = !1;
				break;
			case 4:
				i = y0, y0 = v0, r = pr(), o = hv, hv = b8(e.stateNode.containerInfo), mv(t, e, n), _v(e), hv = o, V && w0 && (T0 = !0), V = r, y0 = i;
				break;
			case 12:
				mv(t, e, n), _v(e);
				break;
			case 31:
				mv(t, e, n), _v(e), i & 4 && (t = e.updateQueue) !== null && (e.updateQueue = null, pv(e, t));
				break;
			case 13:
				mv(t, e, n), _v(e), e.child.flags & 8192 && e.memoizedState !== null != (r !== null && r.memoizedState !== null) && (e2 = dt()), i & 4 && (t = e.updateQueue) !== null && (e.updateQueue = null, pv(e, t));
				break;
			case 22:
				o = e.memoizedState !== null, s = r !== null && r.memoizedState !== null;
				var c = v0, l = G, u = y0;
				v0 = c || o, y0 = u || o, G = l || s, mv(t, e, n), G = l, y0 = u, v0 = c, _v(e), i & 8192 && (t = e.stateNode, t._visibility = o ? t._visibility & -2 : t._visibility | 1, !o || r === null || s || v0 || G || (t = s || G, n = v0, r = G, v0 = o || v0, G = t, Sv(e, 2), v0 = n, G = r), !o && y0 || rv(e, o)), i & 4 && (t = e.updateQueue) !== null && (n = t.retryQueue) !== null && (t.retryQueue = null, pv(e, n));
				break;
			case 19:
				mv(t, e, n), _v(e), i & 4 && (t = e.updateQueue) !== null && (e.updateQueue = null, pv(e, t));
				break;
			case 30:
				i & 512 && (G || r === null || p1(r, r.return)), i = pr(), o = w0, s = (n & 335544064) === n, c = e.memoizedProps, w0 = s && lc(c.default, c.update) !== "none", mv(t, e, n), _v(e), s && r !== null && V && (e.flags |= 4), w0 = o, V = i;
				break;
			case 21: break;
			case 7: i & 512 && (G || r === null || p1(r, r.return)), r && r.stateNode !== null && (r.stateNode._fragmentFiber = e);
			default: mv(t, e, n), _v(e);
		}
	}
	function _v(e) {
		var t = e.flags;
		if (t & 2) {
			try {
				for (var n, r = e.return; r !== null;) {
					if (x1(r)) {
						n = r;
						break;
					}
					r = r.return;
				}
				r = null;
				for (var i = e.return; i !== null;) {
					if (v1(i)) {
						var o = i.stateNode;
						r === null ? r = [o] : r.push(o);
					}
					if (_1(i)) break;
					i = i.return;
				}
				var s = r;
				if (n == null) throw Error(a(160));
				switch (n.tag) {
					case 27:
						var c = n.stateNode;
						w1(e, S1(e), c, s);
						break;
					case 5:
						var l = n.stateNode;
						n.flags & 32 && (ni(l, ""), n.flags &= -33), w1(e, S1(e), l, s);
						break;
					case 3:
					case 4:
						var u = n.stateNode.containerInfo;
						C1(e, S1(e), u, s);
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
	function vv(e) {
		if (e.subtreeFlags & 1024) for (e = e.child; e !== null;) {
			var t = e;
			vv(t), t.tag === 5 && t.flags & 1024 && (t = t.stateNode, r5 = !0, t.reset(), r5 = !1), e = e.sibling;
		}
	}
	function yv(e, t) {
		if (t.subtreeFlags & 9270) for (t = t.child; t !== null;) bv(t, e), t = t.sibling;
		else _0(t, !1);
	}
	function bv(e, t) {
		var n = e.alternate;
		if (n === null) l0(e, !1);
		else switch (e.tag) {
			case 3:
				if (E0 = C0 = !1, r0(), yv(t, e), !C0 && !T0) {
					if ((e = n0) !== null) for (var r = 0; r < e.length; r += 3) {
						n = e[r];
						var i = e[r + 1];
						ib(n, e[r + 2]), (n = n.ownerDocument.documentElement) !== null && n.animate({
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
					})), E0 = !0;
				}
				n0 = null;
				break;
			case 5:
				yv(t, e);
				break;
			case 4:
				r = C0, C0 = !1, yv(t, e), C0 && (T0 = !0), C0 = r;
				break;
			case 22:
				e.memoizedState === null && (n.memoizedState === null ? yv(t, e) : l0(e, !1));
				break;
			case 30:
				r = C0, i = r0(), C0 = !1, yv(t, e), C0 && (e.flags |= 4);
				var a = e.memoizedProps, o = e.stateNode;
				t = sc(a, o), o = sc(n.memoizedProps, o);
				var s = lc(a.default, a.update);
				s === "none" ? t = !1 : (a = n.memoizedState, n.memoizedState = null, n = e.child, i0 = 0, t = g0(e, n, t, o, s, a, !0), i0 !== (a === null ? 0 : a.length) && (e.flags |= 32)), e.flags & 4 && t ? (y2(e, e.memoizedProps.onUpdate), n0 = i) : i !== null && (i.push.apply(i, n0), n0 = i), C0 = e.flags & 32 ? !0 : r;
				break;
			default: yv(t, e);
		}
	}
	function xv(e, t) {
		if (t.subtreeFlags & 8772) for (t = t.child; t !== null;) nv(e, t.alternate, t), t = t.sibling;
	}
	function Sv(e, t) {
		for (e = e.child; e !== null;) {
			var n = e, r = t;
			switch (n.tag) {
				case 0:
				case 11:
				case 14:
				case 15:
					l1(4, n, n.return), Sv(n, r);
					break;
				case 1:
					p1(n, n.return);
					var i = n.stateNode;
					typeof i.componentWillUnmount == "function" && d1(n, n.return, i), Sv(n, r);
					break;
				case 27: r & 2 && g8(n.stateNode, n.type, n.memoizedProps);
				case 5:
					p1(n, n.return), n.tag !== 5 && n.tag !== 27 || g1(n), Sv(n, r);
					break;
				case 6:
					g1(n);
					break;
				case 26:
					p1(n, n.return), i = n.stateNode, n.memoizedState !== null || i === null || G || i.parentNode.removeChild(i), Sv(n, r);
					break;
				case 22:
					n.memoizedState === null && Sv(n, r);
					break;
				case 30:
					p1(n, n.return), Sv(n, r);
					break;
				case 7: p1(n, n.return);
				default: Sv(n, r);
			}
			e = e.sibling;
		}
	}
	function Cv(e, t, n) {
		for (n = t.subtreeFlags & 8772 ? n : n & -2, t = t.child; t !== null;) {
			var r = t.alternate, i = e, a = t, o = a.flags, s = !!(n & 1);
			switch (a.tag) {
				case 0:
				case 11:
				case 15:
					Cv(i, a, n), c1(4, a);
					break;
				case 1:
					if (Cv(i, a, n), r = a, typeof (i = r.stateNode).componentDidMount == "function") try {
						i.componentDidMount();
					} catch (e) {
						Z(r, r.return, e);
					}
					if (r = a, (i = r.updateQueue) !== null) {
						var c = r.stateNode;
						try {
							var l = i.shared.hiddenCallbacks;
							if (l !== null) for (i.shared.hiddenCallbacks = null, i = 0; i < l.length; i++) ff(l[i], c);
						} catch (e) {
							Z(r, r.return, e);
						}
					}
					s && o & 64 && u1(a), f1(a, a.return);
					break;
				case 27: n & 2 && T1(a);
				case 5:
					a.tag !== 5 && a.tag !== 27 || h1(a), Cv(i, a, n), s && r === null && o & 4 && y1(a), f1(a, a.return);
					break;
				case 6:
					h1(a);
					break;
				case 26:
					c = a.stateNode, a.memoizedState !== null || c === null || v0 || ux(b8(c.ownerDocument), a.type, c), Cv(i, a, n), s && r === null && o & 4 && y1(a), f1(a, a.return);
					break;
				case 12:
					Cv(i, a, n);
					break;
				case 31:
					Cv(i, a, n), s && o & 4 && dv(i, a);
					break;
				case 13:
					Cv(i, a, n), s && o & 4 && fv(i, a);
					break;
				case 22:
					a.memoizedState === null && Cv(i, a, n), f1(a, a.return);
					break;
				case 30:
					Cv(i, a, n), f1(a, a.return);
					break;
				case 7: f1(a, a.return);
				default: Cv(i, a, n);
			}
			t = t.sibling;
		}
	}
	function wv(e, t) {
		var n = null;
		e !== null && e.memoizedState !== null && e.memoizedState.cachePool !== null && (n = e.memoizedState.cachePool.pool), e = null, t.memoizedState !== null && t.memoizedState.cachePool !== null && (e = t.memoizedState.cachePool.pool), e !== n && (e != null && e.refCount++, n != null && Cu(n));
	}
	function Tv(e, t) {
		e = null, t.alternate !== null && (e = t.alternate.memoizedState.cache), (t = t.memoizedState.cache) !== e && (t.refCount++, e != null && Cu(e));
	}
	function Ev(e, t, n, r) {
		var i = (n & 335544064) === n;
		if (t.subtreeFlags & (i ? 10262 : 10256)) for (t = t.child; t !== null;) ey(e, t, n, r), t = t.sibling;
		else i && h0(t);
	}
	function ey(e, t, n, r) {
		var i = (n & 335544064) === n;
		i && t.alternate === null && t.return !== null && t.return.alternate !== null && m0(t);
		var a = t.flags;
		switch (t.tag) {
			case 0:
			case 11:
			case 15:
				Ev(e, t, n, r), a & 2048 && c1(9, t);
				break;
			case 1:
				Ev(e, t, n, r);
				break;
			case 3:
				Ev(e, t, n, r), i && E0 && (e = e.containerInfo, (e = e.nodeType === 9 ? e.body : e.nodeName === "HTML" ? e.ownerDocument.body : e).style.viewTransitionName === "root" && (e.style.viewTransitionName = ""), (e = e.ownerDocument.documentElement) !== null && e.style.viewTransitionName === "none" && (e.style.viewTransitionName = "")), a & 2048 && (a = null, t.alternate !== null && (a = t.alternate.memoizedState.cache), (t = t.memoizedState.cache) !== a && (t.refCount++, a != null && Cu(a)));
				break;
			case 12:
				if (a & 2048) {
					Ev(e, t, n, r), a = t.stateNode;
					try {
						var o = t.memoizedProps, s = o.id, c = o.onPostCommit;
						typeof c == "function" && c(s, t.alternate === null ? "mount" : "update", a.passiveEffectDuration, -0);
					} catch (e) {
						Z(t, t.return, e);
					}
				} else Ev(e, t, n, r);
				break;
			case 31:
			case 13:
				Ev(e, t, n, r);
				break;
			case 23: break;
			case 22:
				o = t.stateNode, s = t.alternate, t.memoizedState === null ? (i && s !== null && s.memoizedState !== null && m0(t), o._visibility & 2 ? Ev(e, t, n, r) : (o._visibility |= 2, ty(e, t, n, r, !!(t.subtreeFlags & 10256)))) : (i && s !== null && s.memoizedState === null && m0(s), o._visibility & 2 ? Ev(e, t, n, r) : ny(e, t)), a & 2048 && wv(s, t);
				break;
			case 24:
				Ev(e, t, n, r), a & 2048 && Tv(t.alternate, t);
				break;
			case 30:
				i && (a = t.alternate) !== null && (s0(a.child, !0), s0(t.child, !0)), Ev(e, t, n, r);
				break;
			default: Ev(e, t, n, r);
		}
	}
	function ty(e, t, n, r, i) {
		for (i &&= !!(t.subtreeFlags & 10256), t = t.child; t !== null;) {
			var a = e, o = t, s = n, c = r, l = o.flags;
			switch (o.tag) {
				case 0:
				case 11:
				case 15:
					ty(a, o, s, c, i), c1(8, o);
					break;
				case 23: break;
				case 22:
					var u = o.stateNode;
					o.memoizedState === null ? (u._visibility |= 2, ty(a, o, s, c, i)) : u._visibility & 2 ? ty(a, o, s, c, i) : ny(a, o), i && l & 2048 && wv(o.alternate, o);
					break;
				case 24:
					ty(a, o, s, c, i), i && l & 2048 && Tv(o.alternate, o);
					break;
				default: ty(a, o, s, c, i);
			}
			t = t.sibling;
		}
	}
	function ny(e, t) {
		if (t.subtreeFlags & 10256) for (t = t.child; t !== null;) {
			var n = e, r = t, i = r.flags;
			switch (r.tag) {
				case 22:
					ny(n, r), i & 2048 && wv(r.alternate, r);
					break;
				case 24:
					ny(n, r), i & 2048 && Tv(r.alternate, r);
					break;
				default: ny(n, r);
			}
			t = t.sibling;
		}
	}
	var ry = 8192;
	function iy(e, t, n) {
		if (e.subtreeFlags & ry) for (e = e.child; e !== null;) ay(e, t, n), e = e.sibling;
	}
	function ay(e, t, n) {
		switch (e.tag) {
			case 26:
				iy(e, t, n), e.flags & ry && (e.memoizedState === null ? (e = e.stateNode, (t & 335544128) === t && mx(n, e)) : hx(n, hv, e.memoizedState, e.memoizedProps));
				break;
			case 5:
				iy(e, t, n), e.flags & ry && (e = e.stateNode, (t & 335544128) === t && mx(n, e));
				break;
			case 3:
			case 4:
				var r = hv;
				hv = b8(e.stateNode.containerInfo), iy(e, t, n), hv = r;
				break;
			case 22:
				e.memoizedState === null && ((r = e.alternate) !== null && r.memoizedState !== null ? (r = ry, ry = 16777216, iy(e, t, n), ry = r) : iy(e, t, n));
				break;
			case 30:
				if ((e.flags & ry) !== 0 && (r = e.memoizedProps.name) != null && r !== "auto") {
					var i = e.stateNode;
					i.paired = null, e0 === null && (e0 = /* @__PURE__ */ new Map()), e0.set(r, i);
				}
				iy(e, t, n);
				break;
			default: iy(e, t, n);
		}
	}
	function oy(e) {
		var t = e.alternate;
		if (t !== null && (e = t.child) !== null) {
			t.child = null;
			do
				t = e.sibling, e.sibling = null, e = t;
			while (e !== null);
		}
	}
	function sy(e) {
		var t = e.deletions;
		if (e.flags & 16) {
			if (t !== null) for (var n = 0; n < t.length; n++) {
				var r = t[n];
				S0 = r, uy(r, e);
			}
			oy(e);
		}
		if (e.subtreeFlags & 10256) for (e = e.child; e !== null;) cy(e), e = e.sibling;
	}
	function cy(e) {
		switch (e.tag) {
			case 0:
			case 11:
			case 15:
				sy(e), e.flags & 2048 && l1(9, e, e.return);
				break;
			case 3:
			case 12:
				sy(e);
				break;
			case 22:
				var t = e.stateNode;
				e.memoizedState !== null && t._visibility & 2 && (e.return === null || e.return.tag !== 13) ? (t._visibility &= -3, ly(e)) : sy(e);
				break;
			default: sy(e);
		}
	}
	function ly(e) {
		var t = e.deletions;
		if (e.flags & 16) {
			if (t !== null) for (var n = 0; n < t.length; n++) {
				var r = t[n];
				S0 = r, uy(r, e);
			}
			oy(e);
		}
		for (e = e.child; e !== null;) {
			switch ((t = e).tag) {
				case 0:
				case 11:
				case 15:
					l1(8, t, t.return), ly(t);
					break;
				case 22:
					(n = t.stateNode)._visibility & 2 && (n._visibility &= -3, ly(t));
					break;
				default: ly(t);
			}
			e = e.sibling;
		}
	}
	function uy(e, t) {
		for (; S0 !== null;) {
			var n = S0;
			switch (n.tag) {
				case 0:
				case 11:
				case 15:
					l1(8, n, t);
					break;
				case 23:
				case 22:
					if (n.memoizedState !== null && n.memoizedState.cachePool !== null) {
						var r = n.memoizedState.cachePool.pool;
						r != null && r.refCount++;
					}
					break;
				case 24: Cu(n.memoizedState.cache);
			}
			if ((r = n.child) !== null) r.return = n, S0 = r;
			else for (n = e; S0 !== null;) {
				r = S0;
				var i = r.sibling, a = r.return;
				if (ov(r), r === n) {
					S0 = null;
					break;
				}
				if (i !== null) {
					i.return = a, S0 = i;
					break;
				}
				S0 = a;
			}
		}
	}
	var dy = {
		getCacheForType: function(e) {
			var t = hu(xu), n = t.data.get(e);
			return n === void 0 && (n = e(), t.data.set(e, n)), n;
		},
		cacheSignal: function() {
			return hu(xu).controller.signal;
		}
	}, fy = typeof WeakMap == "function" ? WeakMap : Map, K = 0, q = null, J = null, Y = 0, X = 0, py = null, my = !1, hy = !1, gy = !1, _y = 0, vy = 0, yy = 0, by = 0, xy = 0, Sy = 0, Cy = 0, wy = null, Ty = null, Ey = !1, e2 = 0, t2 = 0, n2 = 1e400, r2 = null, i2 = null, a2 = 0, o2 = null, s2 = null, c2 = 0, l2 = 0, u2 = null, d2 = null, f2 = null, p2 = null, m2 = null, h2 = 0, g2 = null;
	function _2() {
		return K & 2 && Y !== 0 ? Y & -Y : N.T === null ? pn() : h3();
	}
	function v2() {
		if (Sy === 0) {
			if (!(Y & 536870912) || H) {
				var e = Tt;
				!((Tt <<= 1) & 3932160) && (Tt = 262144), Sy = e;
			} else Sy = 536870912;
		}
		return (e = yf.current) !== null && (e.flags |= 32), Sy;
	}
	function y2(e, t) {
		if (t != null) {
			var n = e.stateNode, r = n.ref;
			r === null && (r = n.ref = db(sc(e.memoizedProps, n))), p2 === null && (p2 = []), p2.push(t.bind(null, r));
		}
	}
	function b2(e, t, n) {
		(e === q && (X === 2 || X === 9) || e.cancelPendingCommit !== null) && (e4(e, 0), w2(e, Y, Sy, !1)), sn(e, n), K & 2 && e === q || (e === q && (!(K & 2) && (by |= n), vy === 4 && w2(e, Y, Sy, !1)), c3(e));
	}
	function x2(e, t, n) {
		if (K & 6) throw Error(a(327));
		var r = !n && !(t & 127) && (t & e.expiredLanes) === 0 || tn(e, t), i = r ? function(e, t) {
			var n = K;
			K |= 2;
			var r = r4(), i = i4();
			q !== e || Y !== t ? (r2 = null, n2 = dt() + 500, e4(e, t)) : hy = tn(e, t);
			e: do
				try {
					if (X !== 0 && J !== null) {
						t = J;
						var o = py;
						t: switch (X) {
							case 1:
								X = 0, py = null, d4(e, t, o, 1);
								break;
							case 2:
							case 9:
								if (md(o)) {
									X = 0, py = null, u4(t);
									break;
								}
								t = function() {
									X !== 2 && X !== 9 || q !== e || (X = 7), c3(e);
								}, o.then(t, t);
								break e;
							case 3:
								X = 7;
								break e;
							case 4:
								X = 5;
								break e;
							case 7:
								md(o) ? (X = 0, py = null, u4(t)) : (X = 0, py = null, d4(e, t, o, 7));
								break;
							case 5:
								var s = null;
								switch (J.tag) {
									case 26: s = J.memoizedState;
									case 5:
									case 27:
										var c = J;
										if (s ? fx(s) : c.stateNode.complete) {
											X = 0, py = null;
											var l = c.sibling;
											if (l !== null) J = l;
											else {
												var u = c.return;
												u === null ? J = null : (J = u, f4(u));
											}
											break t;
										}
								}
								X = 0, py = null, d4(e, t, o, 5);
								break;
							case 6:
								X = 0, py = null, d4(e, t, o, 6);
								break;
							case 8:
								E2(), vy = 6;
								break e;
							default: throw Error(a(462));
						}
					}
					c4();
					break;
				} catch (t) {
					t4(e, t);
				}
			while (1);
			return su = ou = null, N.H = r, N.A = i, K = n, J === null ? (q = null, Y = 0, mc(), vy) : 0;
		}(e, t) : o4(e, t, !0), o = r;
		do {
			if (i === 0) {
				hy && !r && w2(e, t, 0, !1);
				break;
			}
			if (n = e.current.alternate, o && !C2(n)) i = o4(e, t, !1), o = !1;
			else {
				if (i === 2) {
					if (o = t, e.errorRecoveryDisabledLanes & o) var s = 0;
					else s = e.pendingLanes & -536870913, s = s === 0 ? s & 536870912 ? 536870912 : 0 : s;
					if (s !== 0) {
						t = s;
						e: {
							var c = e;
							i = wy;
							var l = c.current.memoizedState.isDehydrated;
							if (l && (e4(c, s).flags |= 256), (s = o4(c, s, !1)) !== 2 && s !== 6) {
								if (gy && !l) {
									c.errorRecoveryDisabledLanes |= o, by |= o, i = 4;
									break e;
								}
								o = Ty, Ty = i, o !== null && (Ty === null ? Ty = o : Ty.push.apply(Ty, o));
							}
							i = s;
						}
						if (o = !1, i !== 2) continue;
					}
				}
				if (i === 1) {
					e4(e, 0), w2(e, t, 0, !0);
					break;
				}
				e: {
					switch (r = e, o = i) {
						case 0:
						case 1: throw Error(a(345));
						case 4: if ((t & 4194048) !== t && (t & 62914560) !== t) break;
						case 6:
							w2(r, t, Sy, !my);
							break e;
						case 2:
							Ty = null;
							break;
						case 3:
						case 5: break;
						default: throw Error(a(329));
					}
					if ((t & 62914560) === t && (i = e2 + 300 - dt(), 10 < i)) {
						if (w2(r, t, Sy, !my), en(r, 0, !0) !== 0) break e;
						c2 = t, r.timeoutHandle = x6(S2.bind(null, r, n, Ty, r2, Ey, t, Sy, by, Cy, my, o, "Throttled", -0, 0), i);
						break e;
					}
					S2(r, n, Ty, r2, Ey, t, Sy, by, Cy, my, o, null, -0, 0);
				}
				break;
			}
		} while (1);
		c3(e);
	}
	function S2(e, t, n, r, i, a, o, s, c, l, u, d, f, p) {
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
			unsuspend: ui
		}, e0 = null, ay(t, a, d), h && (m = d, h = e.containerInfo, (h = (h.nodeType === 9 ? h : h.ownerDocument).__reactViewTransition) != null && (m.count++, m.waitingForViewTransition = !0, m = vx.bind(m), h.finished.then(m, m))), m = (a & 62914560) === a ? e2 - dt() : (a & 4194048) === a ? t2 - dt() : 0, (m = function(e, t) {
			return e.stylesheets && e.count === 0 && xx(e, e.stylesheets), 0 < e.count || 0 < e.imgCount ? function(n) {
				var r = setTimeout(function() {
					if (e.stylesheets && xx(e, e.stylesheets), e.unsuspend) {
						var t = e.unsuspend;
						e.unsuspend = null, t();
					}
				}, 6e4 + t);
				0 < e.imgBytes && gx === 0 && (gx = 62500 * function() {
					if (typeof performance.getEntriesByType == "function") {
						for (var e = 0, t = 0, n = performance.getEntriesByType("resource"), r = 0; r < n.length; r++) {
							var i = n[r], a = i.transferSize, o = i.initiatorType, s = i.duration;
							if (a && s && f6(o)) {
								for (o = 0, s = i.responseEnd, r += 1; r < n.length; r++) {
									var c = n[r], l = c.startTime;
									if (l > s) break;
									var u = c.transferSize, d = c.initiatorType;
									u && f6(d) && (c = c.responseEnd, o += u * (c < s ? 1 : (s - l) / (c - l)));
								}
								if (--r, t += 8 * (a + o) / (i.duration / 1e3), e++, 10 < e) break;
							}
						}
						if (0 < e) return t / e / 1e6;
					}
					return navigator.connection && typeof (e = navigator.connection.downlink) == "number" ? e : 5;
				}());
				var i = setTimeout(function() {
					if (e.waitingForImages = !1, e.count === 0 && (e.stylesheets && xx(e, e.stylesheets), e.unsuspend)) {
						var t = e.unsuspend;
						e.unsuspend = null, t();
					}
				}, (e.imgBytes > gx ? 50 : 800) + t);
				return e.unsuspend = n, function() {
					e.unsuspend = null, clearTimeout(r), clearTimeout(i);
				};
			} : null;
		}(d, m)) !== null) ? (c2 = a, e.cancelPendingCommit = m(m4.bind(null, e, t, a, n, r, i, o, s, c, l, u, d, null, f, p)), w2(e, a, o, !l)) : m4(e, t, a, n, r, i, o, s, c, l, u, d);
	}
	function C2(e) {
		for (var t = e;;) {
			var n = t.tag;
			if ((n === 0 || n === 11 || n === 15) && t.flags & 16384 && (n = t.updateQueue) !== null && (n = n.stores) !== null) for (var r = 0; r < n.length; r++) {
				var i = n[r], a = i.getSnapshot;
				i = i.value;
				try {
					if (!is(a(), i)) return !1;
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
	function w2(e, t, n, r) {
		t = nn(e, t), t &= ~xy, t &= ~by, e.suspendedLanes |= t, e.pingedLanes &= ~t, r && (e.warmLanes |= t), r = e.expirationTimes;
		for (var i = t; 0 < i;) {
			var a = 31 - R(i), o = 1 << a;
			r[a] = -1, i &= ~o;
		}
		n !== 0 && cn(e, n, t);
	}
	function T2() {
		return K & 6 ? !0 : (l3(0, !1), !1);
	}
	function E2() {
		if (J !== null) {
			if (X === 0) var e = J.return;
			else e = J, su = ou = null, bp(e), bd = null, xd = 0, e = J;
			for (; e !== null;) s1(e.alternate, e), e = e.return;
			J = null;
		}
	}
	function e4(e, t) {
		var n = e.timeoutHandle;
		return n !== -1 && (e.timeoutHandle = -1, S6(n)), (n = e.cancelPendingCommit) !== null && (e.cancelPendingCommit = null, n()), c2 = 0, E2(), q = e, J = n = wc(e.current, null), Y = t, X = 0, py = null, my = !1, hy = tn(e, t), gy = !1, Cy = Sy = xy = by = yy = vy = 0, Ty = wy = null, Ey = !1, _y = nn(e, t), mc(), n;
	}
	function t4(e, t) {
		U = null, N.H = ng, t === ud || t === fd ? (t = vd(), X = 3) : t === dd ? (t = vd(), X = 4) : X = t === bg ? 8 : typeof t == "object" && t && typeof t.then == "function" ? 6 : 1, py = t, J === null && (vy = 1, mg(e, al(t, e.current)));
	}
	function n4() {
		var e = yf.current;
		return e === null ? !0 : (Y & 4194048) === Y ? bf === null : (Y & 62914560) === Y || Y & 536870912 ? e === bf : !1;
	}
	function r4() {
		var e = N.H;
		return N.H = ng, e === null ? ng : e;
	}
	function i4() {
		var e = N.A;
		return N.A = dy, e;
	}
	function a4() {
		vy = 4, my || (Y & 4194048) !== Y && yf.current !== null || (hy = !0), !(yy & 0x7ffffff) && !(by & 0x7ffffff) || q === null || w2(q, Y, Sy, !1);
	}
	function o4(e, t, n) {
		var r = K;
		K |= 2;
		var i = r4(), a = i4();
		(q !== e || Y !== t) && (r2 = null, e4(e, t)), t = !1;
		var o = vy;
		e: do
			try {
				if (X !== 0 && J !== null) {
					var s = J, c = py;
					switch (X) {
						case 8:
							E2(), o = 6;
							break e;
						case 3:
						case 2:
						case 9:
						case 6:
							yf.current === null && (t = !0);
							var l = X;
							if (X = 0, py = null, d4(e, s, c, l), n && hy) {
								o = 0;
								break e;
							}
							break;
						default: l = X, X = 0, py = null, d4(e, s, c, l);
					}
				}
				s4(), o = vy;
				break;
			} catch (t) {
				t4(e, t);
			}
		while (1);
		return t && e.shellSuspendCounter++, su = ou = null, K = r, N.H = i, N.A = a, J === null && (q = null, Y = 0, mc()), o;
	}
	function s4() {
		for (; J !== null;) l4(J);
	}
	function c4() {
		for (; J !== null && !I();) l4(J);
	}
	function l4(e) {
		var t = T_(e.alternate, e, _y);
		e.memoizedProps = e.pendingProps, t === null ? f4(e) : J = t;
	}
	function u4(e) {
		var t = e, n = t.alternate;
		switch (t.tag) {
			case 15:
			case 0:
				t = s_(n, t, t.pendingProps, t.type, void 0, Y);
				break;
			case 11:
				t = s_(n, t, t.pendingProps, t.type.render, t.ref, Y);
				break;
			case 5:
				bp(t);
				var r = t;
				r === bl && (H ? (eu(r), r.tag === 5 && r.stateNode != null && (xl = r.stateNode)) : (eu(r), H = !0));
			default: s1(n, t), t = J = Tc(t, _y), t = T_(n, t, _y);
		}
		e.memoizedProps = e.pendingProps, t === null ? f4(e) : J = t;
	}
	function d4(e, t, n, r) {
		su = ou = null, bp(t), bd = null, xd = 0;
		var i = t.return;
		try {
			if (yg(e, i, t, n, Y)) {
				vy = 1, mg(e, al(n, e.current)), J = null;
				return;
			}
		} catch (t) {
			if (i !== null) throw J = i, t;
			vy = 1, mg(e, al(n, e.current)), J = null;
			return;
		}
		t.flags & 32768 ? (H || r === 1 ? e = !0 : hy || Y & 536870912 ? e = !1 : (my = e = !0, (r === 2 || r === 9 || r === 3 || r === 6) && (r = yf.current) !== null && r.tag === 13 && (r.flags |= 16384)), p4(t, e)) : f4(t);
	}
	function f4(e) {
		var t = e;
		do {
			if (t.flags & 32768) {
				p4(t, my);
				return;
			}
			e = t.return;
			var n = a1(t.alternate, t, _y);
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
		vy === 0 && (vy = 5);
	}
	function p4(e, t) {
		do {
			var n = o1(e.alternate, e);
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
		vy = 6, J = null;
	}
	function m4(e, t, n, r, i, o, s, c, l, u, d, f) {
		e.cancelPendingCommit = null;
		do
			x4();
		while (a2 !== 0);
		if (K & 6) throw Error(a(327));
		if (t !== null) {
			if (t === e.current) throw Error(a(177));
			e === q && (J = q = null, Y = 0), s2 = t, o2 = e, c2 = n, u2 = i, d2 = r, function(e, t, n, r, i, a, o) {
				var s = t.lanes | t.childLanes;
				if (l2 = s, s |= pc, function(e, t, n, r, i, a) {
					var o = e.pendingLanes;
					e.pendingLanes = n, e.suspendedLanes = 0, e.pingedLanes = 0, e.warmLanes = 0, e.expiredLanes &= n, e.entangledLanes &= n, e.errorRecoveryDisabledLanes &= n, e.shellSuspendCounter = 0;
					var s = e.entanglements, c = e.expirationTimes, l = e.hiddenUpdates;
					for (n = o & ~n; 0 < n;) {
						var u = 31 - R(n), d = 1 << u;
						s[u] = 0, c[u] = -1;
						var f = l[u];
						if (f !== null) for (l[u] = null, u = 0; u < f.length; u++) {
							var p = f[u];
							p !== null && (p.lane &= -536870913);
						}
						n &= ~d;
					}
					r !== 0 && cn(e, r, 0), a !== 0 && i === 0 && e.tag !== 0 && (e.suspendedLanes |= a & ~(o & ~t));
				}(e, n, s, r, i, a), p2 = null, (n & 335544064) === n ? (m2 = function(e) {
					var t = e.transitionTypes;
					return e.transitionTypes = null, t;
				}(e), r = 10262) : (m2 = null, r = 10256), (t.subtreeFlags & r) !== 0 || (t.flags & r) !== 0 ? (e.callbackNode = null, e.callbackPriority = 0, function(e, t) {
					return ct(e, t);
				}(ht, function() {
					return S4(), null;
				})) : (e.callbackNode = null, e.callbackPriority = 0), E1 = !1, r = !!(t.flags & 13878), t.subtreeFlags & 13878 || r) {
					r = N.T, N.T = null, i = P.p, P.p = 2, a = K, K |= 4;
					try {
						ev(e, t, n);
					} finally {
						K = a, P.p = i, N.T = r;
					}
				}
				a2 = 1, E1 ? f2 = function(e, t, n, r, i, a, o, s, c) {
					var l = t.nodeType === 9 ? t : t.ownerDocument;
					try {
						var u = l.startViewTransition({
							update: function() {
								var t = l.defaultView, n = t.navigation && t.navigation.transition, o = l.fonts.status;
								r();
								var s = [];
								if (o === "loaded" && (cb(l), l.fonts.status === "loading" && s.push(l.fonts.ready)), o = s.length, e !== null) for (var c = e.suspenseyImages, u = 0, d = 0; d < c.length; d++) {
									var f = c[d];
									if (!f.complete) {
										var p = f.getBoundingClientRect();
										if (0 < p.bottom && 0 < p.right && p.top < t.innerHeight && p.left < t.innerWidth) {
											if ((u += px(f)) > gx) {
												s.length = o;
												break;
											}
											f = new Promise(lb.bind(f)), s.push(f);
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
				}(o, e.containerInfo, m2, _4, v4, g4, y4, S4, h4, null, null) : (_4(), v4(), y4());
			}(e, t, n, s, c, l, f);
		}
	}
	function h4(e) {
		a2 !== 0 && (0, o2.onRecoverableError)(e, { componentStack: null });
	}
	function g4() {
		a2 === 3 && (a2 = 0, bv(s2, o2), a2 = 4);
	}
	function _4() {
		if (a2 === 1) {
			a2 = 0;
			var e = o2, t = s2, n = c2, r = !!(t.flags & 13878);
			if (t.subtreeFlags & 13878 || r) {
				r = N.T, N.T = null;
				var i = P.p;
				P.p = 2;
				var a = K;
				K |= 4;
				try {
					w0 = T0 = !1, gv(t, e, n), n = m6;
					var o = us(e.containerInfo), s = n.focusedElem, c = n.selectionRange;
					if (o !== s && s && s.ownerDocument && ls(s.ownerDocument.documentElement, s)) {
						if (c !== null && ds(s)) {
							var l = c.start, u = c.end;
							if (u === void 0 && (u = l), "selectionStart" in s) s.selectionStart = l, s.selectionEnd = Math.min(u, s.value.length);
							else {
								var d = s.ownerDocument || document, f = d && d.defaultView || window;
								if (f.getSelection) {
									var p = f.getSelection(), m = s.textContent.length, h = Math.min(c.start, m), g = c.end === void 0 ? h : Math.min(c.end, m);
									!p.extend && h > g && (o = g, g = h, h = o);
									var _ = cs(s, h), v = cs(s, g);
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
					r5 = !!p6, m6 = p6 = null;
				} finally {
					K = a, P.p = i, N.T = r;
				}
			}
			e.current = t, a2 = 2;
		}
	}
	function v4() {
		if (a2 === 2) {
			a2 = 0;
			var e = o2, t = s2, n = !!(t.flags & 8772);
			if (t.subtreeFlags & 8772 || n) {
				n = N.T, N.T = null;
				var r = P.p;
				P.p = 2;
				var i = K;
				K |= 4;
				try {
					nv(e, t.alternate, t);
				} finally {
					K = i, P.p = r, N.T = n;
				}
			}
			a2 = 3;
		}
	}
	function y4() {
		if (a2 === 4 || a2 === 3) {
			a2 = 0;
			var e = f2;
			f2 = null, ut();
			var t = o2, n = s2, r = c2, i = d2, a = (r & 335544064) === r ? 10262 : 10256;
			if ((n.subtreeFlags & a) !== 0 || (n.flags & a) !== 0 ? a2 = 5 : (a2 = 0, s2 = o2 = null, b4(t, t.pendingLanes)), (a = t.pendingLanes) === 0 && (i2 = null), fn(r), n = n.stateNode, L && typeof L.onCommitFiberRoot == "function") try {
				L.onCommitFiberRoot(bt, n, void 0, (n.current.flags & 128) == 128);
			} catch {}
			if (i !== null) {
				n = N.T, a = P.p, P.p = 2, N.T = null;
				try {
					for (var o = t.onRecoverableError, s = 0; s < i.length; s++) {
						var c = i[s];
						o(c.value, { componentStack: c.stack });
					}
				} finally {
					N.T = n, P.p = a;
				}
			}
			if (i = p2, o = m2, m2 = null, i !== null && (p2 = null, o === null && (o = []), e !== null)) for (c = 0; c < i.length; c++) (n = (0, i[c])(o)) !== void 0 && e.finished.finally(n);
			c2 & 3 && x4(), c3(t), a = t.pendingLanes, r & 261930 && a & 42 ? t === g2 ? h2++ : (h2 = 0, g2 = t) : (h2 = 0, g2 = null), l3(0, !1);
		}
	}
	function b4(e, t) {
		(e.pooledCacheLanes &= t) === 0 && (t = e.pooledCache) != null && (e.pooledCache = null, Cu(t));
	}
	function x4() {
		return f2 !== null && (f2.skipTransition(), f2 = null), _4(), v4(), y4(), S4();
	}
	function S4() {
		if (a2 !== 5) return !1;
		var e = o2, t = l2;
		l2 = 0;
		var n = fn(c2), r = N.T, i = P.p;
		try {
			P.p = 32 > n ? 32 : n, N.T = null, n = u2, u2 = null;
			var o = o2, s = c2;
			if (a2 = 0, s2 = o2 = null, c2 = 0, K & 6) throw Error(a(331));
			var c = K;
			if (K |= 4, cy(o.current), ey(o, o.current, s, n), K = c, l3(0, !1), L && typeof L.onPostCommitFiberRoot == "function") try {
				L.onPostCommitFiberRoot(bt, o);
			} catch {}
			return !0;
		} finally {
			P.p = i, N.T = r, b4(e, t);
		}
	}
	function C4(e, t, n) {
		t = al(n, t), t = gg(e.stateNode, t, 2), (e = of(e, t, 2)) !== null && (sn(e, 2), c3(e));
	}
	function Z(e, t, n) {
		if (e.tag === 3) C4(e, e, n);
		else for (; t !== null;) {
			if (t.tag === 3) {
				C4(t, e, n);
				break;
			}
			if (t.tag === 1) {
				var r = t.stateNode;
				if (typeof t.type.getDerivedStateFromError == "function" || typeof r.componentDidCatch == "function" && (i2 === null || !i2.has(r))) {
					e = al(n, e), n = _g(2), (r = of(t, n, 2)) !== null && (vg(n, r, t, e), sn(r, 2), c3(r));
					break;
				}
			}
			t = t.return;
		}
	}
	function w4(e, t, n) {
		var r = e.pingCache;
		if (r === null) {
			r = e.pingCache = new fy();
			var i = /* @__PURE__ */ new Set();
			r.set(t, i);
		} else (i = r.get(t)) === void 0 && (i = /* @__PURE__ */ new Set(), r.set(t, i));
		i.has(n) || (gy = !0, i.add(n), e = T4.bind(null, e, t, n), t.then(e, e));
	}
	function T4(e, t, n) {
		var r = e.pingCache;
		r !== null && r.delete(t), e.pingedLanes |= e.suspendedLanes & n, e.warmLanes &= ~n, q === e && (Y & n) === n && (vy === 4 || vy === 3 && (Y & 62914560) === Y && 300 > dt() - e2 ? K & 2 ? xy |= n : e4(e, 0) : xy |= n, Cy === Y && (Cy = 0)), c3(e);
	}
	function E4(e, t) {
		t === 0 && (t = an()), (e = _c(e, t)) !== null && (sn(e, t), c3(e));
	}
	function e3(e) {
		var t = e.memoizedState, n = 0;
		t !== null && (n = t.retryLane), E4(e, n);
	}
	function t3(e, t) {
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
		r !== null && r.delete(t), E4(e, n);
	}
	var n3 = null, r3 = null, i3 = !1, a3 = !1, o3 = !1, s3 = 0;
	function c3(e) {
		e !== r3 && e.next === null && (r3 === null ? n3 = r3 = e : r3 = r3.next = e), a3 = !0, i3 || (i3 = !0, T6(function() {
			K & 6 ? ct(pt, u3) : d3();
		}));
	}
	function l3(e, t) {
		if (!o3 && a3) {
			o3 = !0;
			do
				for (var n = !1, r = n3; r !== null;) {
					if (!t) {
						if (e !== 0) {
							var i = r.pendingLanes;
							if (i === 0) var a = 0;
							else {
								var o = r.suspendedLanes, s = r.pingedLanes;
								a = (1 << 31 - R(42 | e) + 1) - 1, a &= i & ~(o & ~s), a = a & 0xc000095 ? a & 0xc000095 | 1 : a ? a | 2 : 0;
							}
							a !== 0 && (n = !0, m3(r, a));
						} else a = Y, !((a = en(r, r === q ? a : 0, r.cancelPendingCommit !== null || r.timeoutHandle !== -1)) & 3) || tn(r, a) || (n = !0, m3(r, a));
					}
					r = r.next;
				}
			while (n);
			o3 = !1;
		}
	}
	function u3() {
		d3();
	}
	function d3() {
		a3 = i3 = !1;
		var e = 0;
		s3 !== 0 && function() {
			var e = window.event;
			return e && e.type === "popstate" ? e !== b6 && (b6 = e, !0) : (b6 = null, !1);
		}() && (e = s3);
		for (var t = dt(), n = null, r = n3; r !== null;) {
			var i = r.next, a = f3(r, t);
			a === 0 ? (r.next = null, n === null ? n3 = i : n.next = i, i === null && (r3 = n)) : (n = r, (e !== 0 || a & 3) && (a3 = !0)), r = i;
		}
		a2 !== 0 && a2 !== 5 || l3(e, !1), s3 !== 0 && (s3 = 0);
	}
	function f3(e, t) {
		for (var n = e.suspendedLanes, r = e.pingedLanes, i = e.expirationTimes, a = e.pendingLanes & -62914561; 0 < a;) {
			var o = 31 - R(a), s = 1 << o, c = i[o];
			c === -1 ? ((s & n) === 0 || (s & r) !== 0) && (i[o] = rn(s, t)) : c <= t && (e.expiredLanes |= s), a &= ~s;
		}
		if (t = q, n = Y, n = en(e, e === t ? n : 0, e.cancelPendingCommit !== null || e.timeoutHandle !== -1), r = e.callbackNode, n === 0 || e === t && (X === 2 || X === 9) || e.cancelPendingCommit !== null) return r !== null && r !== null && lt(r), e.callbackNode = null, e.callbackPriority = 0;
		if (!(n & 3) || tn(e, n)) {
			if ((t = n & -n) === e.callbackPriority) return t;
			switch (r !== null && lt(r), fn(n)) {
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
			return r = p3.bind(null, e), n = ct(n, r), e.callbackPriority = t, e.callbackNode = n, t;
		}
		return r !== null && r !== null && lt(r), e.callbackPriority = 2, e.callbackNode = null, 2;
	}
	function p3(e, t) {
		if (a2 !== 0 && a2 !== 5) return e.callbackNode = null, e.callbackPriority = 0, null;
		var n = e.callbackNode;
		if (x4() && e.callbackNode !== n) return null;
		var r = Y;
		return (r = en(e, e === q ? r : 0, e.cancelPendingCommit !== null || e.timeoutHandle !== -1)) === 0 ? null : (x2(e, r, t), f3(e, dt()), e.callbackNode != null && e.callbackNode === n ? p3.bind(null, e) : null);
	}
	function m3(e, t) {
		if (x4()) return null;
		x2(e, t, !0);
	}
	function h3() {
		if (s3 === 0) {
			var e = td;
			e === 0 && (e = wt, !((wt <<= 1) & 261888) && (wt = 256)), s3 = e;
		}
		return s3;
	}
	function g3(e) {
		return e == null || typeof e == "symbol" || typeof e == "boolean" ? null : typeof e == "function" ? e : li(e);
	}
	for (var _3 = 0; _3 < ic.length; _3++) {
		var v3 = ic[_3];
		ac(v3.toLowerCase(), "on" + (v3[0].toUpperCase() + v3.slice(1)));
	}
	ac(Cs, "onAnimationEnd"), ac(ws, "onAnimationIteration"), ac(Ts, "onAnimationStart"), ac("dblclick", "onDoubleClick"), ac("focusin", "onFocus"), ac("focusout", "onBlur"), ac(Es, "onTransitionRun"), ac(ec, "onTransitionStart"), ac(tc, "onTransitionCancel"), ac(nc, "onTransitionEnd"), lr("onMouseEnter", ["mouseout", "mouseover"]), lr("onMouseLeave", ["mouseout", "mouseover"]), lr("onPointerEnter", ["pointerout", "pointerover"]), lr("onPointerLeave", ["pointerout", "pointerover"]), cr("onChange", "change click focusin focusout input keydown keyup selectionchange".split(" ")), cr("onSelect", "focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" ")), cr("onBeforeInput", [
		"compositionend",
		"keypress",
		"textInput",
		"paste"
	]), cr("onCompositionEnd", "compositionend focusout keydown keypress keyup mousedown".split(" ")), cr("onCompositionStart", "compositionstart focusout keydown keypress keyup mousedown".split(" ")), cr("onCompositionUpdate", "compositionupdate focusout keydown keypress keyup mousedown".split(" "));
	var y3 = "abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "), b3 = new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(y3));
	function x3(e, t) {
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
						uc(e);
					}
					i.currentTarget = null, a = c;
				}
				else for (o = 0; o < r.length; o++) {
					if (s = r[o], c = s.instance, l = s.currentTarget, s = s.listener, c !== a && i.isPropagationStopped()) break e;
					a = s, i.currentTarget = l;
					try {
						a(i);
					} catch (e) {
						uc(e);
					}
					i.currentTarget = null, a = c;
				}
			}
		}
	}
	function Q(e, t) {
		var n = t[yn];
		n === void 0 && (n = t[yn] = /* @__PURE__ */ new Set());
		var r = e + "__bubble";
		n.has(r) || (T3(t, e, 2, !1), n.add(r));
	}
	function S3(e, t, n) {
		var r = 0;
		t && (r |= 4), T3(n, e, r, t);
	}
	var C3 = "_reactListening" + Math.random().toString(36).slice(2);
	function w3(e) {
		if (!e[C3]) {
			e[C3] = !0, or.forEach(function(t) {
				t !== "selectionchange" && (b3.has(t) || S3(t, !1, e), S3(t, !0, e));
			});
			var t = e.nodeType === 9 ? e : e.ownerDocument;
			t === null || t[C3] || (t[C3] = !0, S3("selectionchange", !1, t));
		}
	}
	function T3(e, t, n, r) {
		switch (u5(t)) {
			case 2:
				var i = i5;
				break;
			case 8:
				i = a5;
				break;
			default: i = o5;
		}
		n = i.bind(null, t, n, e), i = void 0, !bi || t !== "touchstart" && t !== "touchmove" && t !== "wheel" || (i = !0), r ? i === void 0 ? e.addEventListener(t, n, !0) : e.addEventListener(t, n, {
			capture: !0,
			passive: i
		}) : i === void 0 ? e.addEventListener(t, n, !1) : e.addEventListener(t, n, { passive: i });
	}
	function E3(e, t, n, r, i) {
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
					if ((s = tr(c)) === null) return;
					if ((l = s.tag) === 5 || l === 6 || l === 26 || l === 27) {
						r = a = s;
						continue e;
					}
					c = c.parentNode;
				}
			}
			r = r.return;
		}
		_i(function() {
			var r = a, i = fi(n), s = [];
			e: {
				var c = rc.get(e);
				if (c !== void 0) {
					var l = ia, u = e;
					switch (e) {
						case "keypress": if (Ei(n) === 0) break e;
						case "keydown":
						case "keyup":
							l = Sa;
							break;
						case "focusin":
							u = "focus", l = pa;
							break;
						case "focusout":
							u = "blur", l = pa;
							break;
						case "beforeblur":
						case "afterblur":
							l = pa;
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
							l = da;
							break;
						case "drag":
						case "dragend":
						case "dragenter":
						case "dragexit":
						case "dragleave":
						case "dragover":
						case "dragstart":
						case "drop":
							l = fa;
							break;
						case "touchcancel":
						case "touchend":
						case "touchmove":
						case "touchstart":
							l = Ta;
							break;
						case Cs:
						case ws:
						case Ts:
							l = ma;
							break;
						case nc:
							l = Ea;
							break;
						case "scroll":
						case "scrollend":
							l = oa;
							break;
						case "wheel":
							l = eo;
							break;
						case "copy":
						case "cut":
						case "paste":
							l = ha;
							break;
						case "gotpointercapture":
						case "lostpointercapture":
						case "pointercancel":
						case "pointerdown":
						case "pointermove":
						case "pointerout":
						case "pointerover":
						case "pointerup":
							l = Ca;
							break;
						case "submit":
							l = wa;
							break;
						case "toggle":
						case "beforetoggle": l = to;
					}
					var d = !!(t & 4), f = !d && (e === "scroll" || e === "scrollend"), p = d ? c === null ? null : c + "Capture" : c;
					d = [];
					for (var m = r, h; m !== null;) {
						var g = m;
						if (h = g.stateNode, (g = g.tag) !== 5 && g !== 26 && g !== 27 || h === null || p === null || (g = vi(m, p)) != null && d.push(e6(m, g, h)), f) break;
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
					if (l = e === "mouseover" || e === "pointerover", c = e === "mouseout" || e === "pointerout", l && n !== di && (u = n.relatedTarget || n.fromElement) && (tr(u) || u[vn])) break e;
					(c || l) && (u = i.window === i ? i : (l = i.ownerDocument) ? l.defaultView || l.parentWindow : window, c ? (l = n.relatedTarget || n.toElement, c = r, (l = l ? tr(l) : null) !== null && (f = o(l), d = l.tag, l !== f || d !== 5 && d !== 27 && d !== 6) && (l = null)) : (c = null, l = r), c !== l && (d = da, g = "onMouseLeave", p = "onMouseEnter", m = "mouse", (e === "pointerout" || e === "pointerover") && (d = Ca, g = "onPointerLeave", p = "onPointerEnter", m = "pointer"), f = c == null ? u : rr(c), h = l == null ? u : rr(l), u = new d(g, m + "leave", c, n, i), u.target = f, u.relatedTarget = h, g = null, tr(i) === r && (d = new d(p, m + "enter", l, n, i), d.target = h, d.relatedTarget = f, g = d), f = g, d = c && l ? S(c, l, n6) : null, c !== null && r6(s, u, c, d, !1), l !== null && f !== null && r6(s, f, l, d, !0)));
				}
				e: {
					if (c = r ? rr(r) : window, (l = c.nodeName && c.nodeName.toLowerCase()) === "select" || l === "input" && c.type === "file") var _ = bo;
					else if (mo(c)) {
						if (xo) _ = rs;
						else {
							_ = ts;
							var v = es;
						}
					} else !(l = c.nodeName) || l.toLowerCase() !== "input" || c.type !== "checkbox" && c.type !== "radio" ? r && oi(r.elementType) && (_ = bo) : _ = ns;
					if (_ &&= _(e, r)) {
						ho(s, _, n, i);
						break e;
					}
					v && v(e, c, r);
				}
				switch (v = r ? rr(r) : window, e) {
					case "focusin":
						(mo(v) || v.contentEditable === "true") && (ps = v, ms = r, hs = null);
						break;
					case "focusout":
						hs = ms = ps = null;
						break;
					case "mousedown":
						gs = !0;
						break;
					case "contextmenu":
					case "mouseup":
					case "dragend":
						gs = !1, _s(s, n, i);
						break;
					case "selectionchange": if (fs) break;
					case "keydown":
					case "keyup": _s(s, n, i);
				}
				var y;
				if (ro) e: {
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
				else fo ? lo(e, n) && (b = "onCompositionEnd") : e === "keydown" && n.keyCode === 229 && (b = "onCompositionStart");
				b && (oo && n.locale !== "ko" && (fo || b !== "onCompositionStart" ? b === "onCompositionEnd" && fo && (y = Ti()) : (Si = i, Ci = "value" in Si ? Si.value : Si.textContent, fo = !0)), v = t6(r, b), 0 < v.length && (b = new ga(b, e, null, n, i), s.push({
					event: b,
					listeners: v
				}), (y || (y = uo(n)) !== null) && (b.data = y))), (y = ao ? function(e, t) {
					switch (e) {
						case "compositionend": return uo(t);
						case "keypress": return t.which === 32 ? (co = !0, so) : null;
						case "textInput": return (e = t.data) === so && co ? null : e;
						default: return null;
					}
				}(e, n) : function(e, t) {
					if (fo) return e === "compositionend" || !ro && lo(e, t) ? (e = Ti(), wi = Ci = Si = null, fo = !1, e) : null;
					switch (e) {
						case "paste": return null;
						case "keypress":
							if (!(t.ctrlKey || t.altKey || t.metaKey) || t.ctrlKey && t.altKey) {
								if (t.char && 1 < t.char.length) return t.char;
								if (t.which) return String.fromCharCode(t.which);
							}
							return null;
						case "compositionend": return oo && t.locale !== "ko" ? null : t.data;
						default: return null;
					}
				}(e, n)) && (b = t6(r, "onBeforeInput"), 0 < b.length && (v = new ga("onBeforeInput", "beforeinput", null, n, i), s.push({
					event: v,
					listeners: b
				}), v.data = y)), function(e, t, n, r, i) {
					if (t === "submit" && n && n.stateNode === i) {
						var a = g3((i[_n] || null).action), o = r.submitter;
						o && (t = (t = o[_n] || null) ? g3(t.formAction) : o.getAttribute("formAction")) !== null && (a = t, o = null);
						var s = new ia("action", "action", null, r, i);
						e.push({
							event: s,
							listeners: [{
								instance: null,
								listener: function() {
									if (r.defaultPrevented) {
										if (s3 !== 0) {
											var e = new FormData(i, o);
											hh(n, {
												pending: !0,
												data: e,
												method: i.method,
												action: a
											}, null, e);
										}
									} else typeof a == "function" && (s.preventDefault(), e = new FormData(i, o), hh(n, {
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
				}(s, e, r, n, i);
			}
			x3(s, t);
		});
	}
	function e6(e, t, n) {
		return {
			instance: e,
			listener: t,
			currentTarget: n
		};
	}
	function t6(e, t) {
		for (var n = t + "Capture", r = []; e !== null;) {
			var i = e, a = i.stateNode;
			if ((i = i.tag) !== 5 && i !== 26 && i !== 27 || a === null || ((i = vi(e, n)) != null && r.unshift(e6(e, i, a)), (i = vi(e, t)) != null && r.push(e6(e, i, a))), e.tag === 3) return r;
			e = e.return;
		}
		return [];
	}
	function n6(e) {
		if (e === null) return null;
		do
			e = e.return;
		while (e && e.tag !== 5 && e.tag !== 27);
		return e || null;
	}
	function r6(e, t, n, r, i) {
		for (var a = t._reactName, o = []; n !== null && n !== r;) {
			var s = n, c = s.alternate, l = s.stateNode;
			if (s = s.tag, c !== null && c === r) break;
			s !== 5 && s !== 26 && s !== 27 || l === null || (c = l, i ? (l = vi(n, a)) != null && o.unshift(e6(n, l, c)) : i || (l = vi(n, a)) != null && o.push(e6(n, l, c))), n = n.return;
		}
		o.length !== 0 && e.push({
			event: t,
			listeners: o
		});
	}
	var i6 = /\r\n?/g, a6 = /\u0000|\uFFFD/g;
	function o6(e) {
		return (typeof e == "string" ? e : "" + e).replace(i6, "\n").replace(a6, "");
	}
	function s6(e, t) {
		return t = o6(t), o6(e) === t;
	}
	function $(e, t, n, r, i, o) {
		switch (n) {
			case "children":
				if (typeof r == "string") t === "body" || t === "textarea" && r === "" || ni(e, r);
				else if (typeof r == "number" || typeof r == "bigint") t !== "body" && ni(e, "" + r);
				else return;
				break;
			case "className":
				hr(e, "class", r);
				break;
			case "tabIndex":
				hr(e, "tabindex", r);
				break;
			case "dir":
			case "role":
			case "viewBox":
			case "width":
			case "height":
				hr(e, n, r);
				break;
			case "style":
				ai(e, r, o);
				return;
			case "data": if (t !== "object") {
				hr(e, "data", r);
				break;
			}
			case "src":
			case "href":
				if (r === "" && (t !== "a" || n !== "href") || r == null || typeof r == "function" || typeof r == "symbol" || typeof r == "boolean") {
					e.removeAttribute(n);
					break;
				}
				r = li(r), e.setAttribute(n, r);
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
				r = li(r), e.setAttribute(n, r);
				break;
			case "onClick":
				r != null && (e.onclick = ui);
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
				n = li(r), e.setAttributeNS("http://www.w3.org/1999/xlink", "xlink:href", n);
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
				Q("beforetoggle", e), Q("toggle", e), mr(e, "popover", r);
				break;
			case "xlinkActuate":
				gr(e, "http://www.w3.org/1999/xlink", "xlink:actuate", r);
				break;
			case "xlinkArcrole":
				gr(e, "http://www.w3.org/1999/xlink", "xlink:arcrole", r);
				break;
			case "xlinkRole":
				gr(e, "http://www.w3.org/1999/xlink", "xlink:role", r);
				break;
			case "xlinkShow":
				gr(e, "http://www.w3.org/1999/xlink", "xlink:show", r);
				break;
			case "xlinkTitle":
				gr(e, "http://www.w3.org/1999/xlink", "xlink:title", r);
				break;
			case "xlinkType":
				gr(e, "http://www.w3.org/1999/xlink", "xlink:type", r);
				break;
			case "xmlBase":
				gr(e, "http://www.w3.org/XML/1998/namespace", "xml:base", r);
				break;
			case "xmlLang":
				gr(e, "http://www.w3.org/XML/1998/namespace", "xml:lang", r);
				break;
			case "xmlSpace":
				gr(e, "http://www.w3.org/XML/1998/namespace", "xml:space", r);
				break;
			case "is":
				mr(e, "is", r);
				break;
			case "innerText":
			case "textContent": return;
			default: if (!(2 < n.length) || n[0] !== "o" && n[0] !== "O" || n[1] !== "n" && n[1] !== "N") n = si.get(n) || n, mr(e, n, r);
			else return;
		}
		V = !0;
	}
	function c6(e, t, n, r, i, o) {
		switch (n) {
			case "style":
				ai(e, r, o);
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
				if (typeof r == "string") ni(e, r);
				else if (typeof r == "number" || typeof r == "bigint") ni(e, "" + r);
				else return;
				break;
			case "onScroll":
				r != null && Q("scroll", e);
				return;
			case "onScrollEnd":
				r != null && Q("scrollend", e);
				return;
			case "onClick":
				r != null && (e.onclick = ui);
				return;
			case "suppressContentEditableWarning":
			case "suppressHydrationWarning":
			case "innerHTML":
			case "ref":
			case "innerText":
			case "textContent": return;
			default:
				if (!sr.hasOwnProperty(n)) e: {
					if (n[0] === "o" && n[1] === "n" && (i = n.endsWith("Capture"), o = n.slice(2, i ? n.length - 7 : void 0), t = e[_n] || null, typeof (t = t == null ? null : t[n]) == "function" && e.removeEventListener(o, t, i), typeof r == "function")) {
						typeof t != "function" && t !== null && (n in e ? e[n] = null : e.hasAttribute(n) && e.removeAttribute(n)), e.addEventListener(o, r, i);
						break e;
					}
					V = !0, n in e ? e[n] = r : !0 === r ? e.setAttribute(n, "") : mr(e, n, r);
				}
				return;
		}
		V = !0;
	}
	function l6(e, t, n) {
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
				wr(e, o, c, l, u, s, i, !1);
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
				t = o, n = s, e.multiple = !!r, t == null ? n != null && Er(e, !!r, n, !0) : Er(e, !!r, t, !1);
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
				ti(e, r, i, o);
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
				for (r = 0; r < y3.length; r++) Q(y3[r], e);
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
			default: if (oi(t)) {
				for (d in n) n.hasOwnProperty(d) && (r = n[d]) !== void 0 && c6(e, t, d, r, n, void 0);
				return;
			}
		}
		for (c in n) n.hasOwnProperty(c) && (r = n[c]) != null && $(e, t, c, r, n, null);
	}
	var u6 = {};
	function d6(e, t, n, r) {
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
							m !== f && (V = !0), o = m;
							break;
						case "name":
							m !== f && (V = !0), i = m;
							break;
						case "checked":
							m !== f && (V = !0), u = m;
							break;
						case "defaultChecked":
							m !== f && (V = !0), d = m;
							break;
						case "value":
							m !== f && (V = !0), s = m;
							break;
						case "defaultValue":
							m !== f && (V = !0), c = m;
							break;
						case "children":
						case "dangerouslySetInnerHTML":
							if (m != null) throw Error(a(137, t));
							break;
						default: m !== f && $(e, t, p, m, r, f);
					}
				}
				Cr(e, s, c, l, u, d, o, i);
				return;
			case "select":
				for (o in m = s = c = p = null, n) if (l = n[o], n.hasOwnProperty(o) && l != null) switch (o) {
					case "value": break;
					case "multiple": m = l;
					default: r.hasOwnProperty(o) || $(e, t, o, null, r, l);
				}
				for (i in r) if (o = r[i], l = n[i], r.hasOwnProperty(i) && (o != null || l != null)) switch (i) {
					case "value":
						o !== l && (V = !0), p = o;
						break;
					case "defaultValue":
						o !== l && (V = !0), c = o;
						break;
					case "multiple": o !== l && (V = !0), s = o;
					default: o !== l && $(e, t, i, o, r, l);
				}
				t = c, n = s, r = m, p == null ? !!r != !!n && (t == null ? Er(e, !!n, n ? [] : "", !1) : Er(e, !!n, t, !0)) : Er(e, !!n, p, !1);
				return;
			case "textarea":
				for (c in m = p = null, n) if (i = n[c], n.hasOwnProperty(c) && i != null && !r.hasOwnProperty(c)) switch (c) {
					case "value":
					case "children": break;
					default: $(e, t, c, null, r, i);
				}
				for (s in r) if (i = r[s], o = n[s], r.hasOwnProperty(s) && (i != null || o != null)) switch (s) {
					case "value":
						i !== o && (V = !0), p = i;
						break;
					case "defaultValue":
						i !== o && (V = !0), m = i;
						break;
					case "children": break;
					case "dangerouslySetInnerHTML":
						if (i != null) throw Error(a(91));
						break;
					default: i !== o && $(e, t, s, i, r, o);
				}
				ei(e, p, m);
				return;
			case "option":
				for (var h in n) p = n[h], n.hasOwnProperty(h) && p != null && !r.hasOwnProperty(h) && (h === "selected" ? e.selected = !1 : $(e, t, h, null, r, p));
				for (l in r) p = r[l], m = n[l], r.hasOwnProperty(l) && p !== m && (p != null || m != null) && (l === "selected" ? (p !== m && (V = !0), e.selected = p && typeof p != "function" && typeof p != "symbol") : $(e, t, l, p, r, m));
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
			default: if (oi(t)) {
				for (var _ in n) p = n[_], n.hasOwnProperty(_) && p !== void 0 && !r.hasOwnProperty(_) && c6(e, t, _, void 0, r, p);
				for (d in r) p = r[d], m = n[d], !r.hasOwnProperty(d) || p === m || p === void 0 && m === void 0 || c6(e, t, d, p, r, m);
				return;
			}
		}
		for (var v in n) p = n[v], n.hasOwnProperty(v) && p != null && !r.hasOwnProperty(v) && $(e, t, v, null, r, p);
		for (f in r) p = r[f], m = n[f], !r.hasOwnProperty(f) || p === m || p == null && m == null || $(e, t, f, p, r, m);
	}
	function f6(e) {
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
	var p6 = null, m6 = null;
	function h6(e) {
		return e.nodeType === 9 ? e : e.ownerDocument;
	}
	function g6(e) {
		switch (e) {
			case "http://www.w3.org/2000/svg": return 1;
			case "http://www.w3.org/1998/Math/MathML": return 2;
			default: return 0;
		}
	}
	function _6(e, t) {
		if (e === 0) switch (t) {
			case "svg": return 1;
			case "math": return 2;
			default: return 0;
		}
		return e === 1 && t === "foreignObject" ? 0 : e;
	}
	function v6(e, t, n, r) {
		return n = h6(n).createElement(e), n[gn] = r, n[_n] = t, l6(n, e, t), B(n), n;
	}
	function y6(e, t) {
		return e === "textarea" || e === "noscript" || typeof t.children == "string" || typeof t.children == "number" || typeof t.children == "bigint" || typeof t.dangerouslySetInnerHTML == "object" && t.dangerouslySetInnerHTML !== null && t.dangerouslySetInnerHTML.__html != null;
	}
	var b6 = null, x6 = typeof setTimeout == "function" ? setTimeout : void 0, S6 = typeof clearTimeout == "function" ? clearTimeout : void 0, C6 = typeof Promise == "function" ? Promise : void 0, w6 = typeof requestAnimationFrame == "function" ? requestAnimationFrame : x6, T6 = typeof queueMicrotask == "function" ? queueMicrotask : C6 === void 0 ? x6 : function(e) {
		return C6.resolve(null).then(e).catch(E6);
	};
	function E6(e) {
		setTimeout(function() {
			throw e;
		});
	}
	function eb(e) {
		return e === "head";
	}
	function tb(e, t) {
		var n = t, r = 0;
		do {
			var i = n.nextSibling;
			if (e.removeChild(n), i && i.nodeType === 8) {
				if ((n = i.data) === "/$" || n === "/&") {
					if (r === 0) {
						e.removeChild(i), t7(t);
						return;
					}
					r--;
				} else if (n === "$" || n === "$?" || n === "$~" || n === "$!" || n === "&") r++;
				else if (n === "html") _8(e.ownerDocument.documentElement);
				else if (n === "head") {
					n = e.ownerDocument.head, _8(n);
					for (var a = n.firstChild; a;) {
						var o = a.nextSibling, s = a.nodeName;
						a[wn] || s === "SCRIPT" || s === "STYLE" || s === "LINK" && a.rel.toLowerCase() === "stylesheet" || n.removeChild(a), a = o;
					}
				} else n === "body" && _8(e.ownerDocument.body);
			}
			n = i;
		} while (n);
		t7(t);
	}
	function nb(e, t) {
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
	function rb(e, t, n) {
		if (t = CSS.escape(t) === t ? t : "r-" + btoa(t).replace(/=/g, ""), e.style.viewTransitionName = t, n != null && (e.style.viewTransitionClass = n), (n = getComputedStyle(e)).display === "inline") {
			if ((t = e.getClientRects()).length === 1) var r = 1;
			else for (var i = r = 0; i < t.length; i++) {
				var a = t[i];
				0 < a.width && 0 < a.height && r++;
			}
			r === 1 && (e = e.style, e.display = t.length === 1 ? "inline-block" : "block", e.marginTop = "-" + n.paddingTop, e.marginBottom = "-" + n.paddingBottom);
		}
	}
	function ib(e, t) {
		e = e.style, t = t.style;
		var n = t == null ? null : t.hasOwnProperty("viewTransitionName") ? t.viewTransitionName : t.hasOwnProperty("view-transition-name") ? t["view-transition-name"] : null;
		e.viewTransitionName = n == null || typeof n == "boolean" ? "" : ("" + n).trim(), n = t == null ? null : t.hasOwnProperty("viewTransitionClass") ? t.viewTransitionClass : t.hasOwnProperty("view-transition-class") ? t["view-transition-class"] : null, e.viewTransitionClass = n == null || typeof n == "boolean" ? "" : ("" + n).trim(), e.display === "inline-block" && (t == null ? e.display = e.margin = "" : (n = t.display, e.display = n == null || typeof n == "boolean" ? "" : n, (n = t.margin) == null ? (n = t.hasOwnProperty("marginTop") ? t.marginTop : t["margin-top"], e.marginTop = n == null || typeof n == "boolean" ? "" : n, t = t.hasOwnProperty("marginBottom") ? t.marginBottom : t["margin-bottom"], e.marginBottom = t == null || typeof t == "boolean" ? "" : t) : e.margin = n));
	}
	function ab(e, t, n) {
		return n = n.ownerDocument.defaultView, {
			rect: e,
			abs: t.position === "absolute" || t.position === "fixed",
			clip: t.clipPath !== "none" || t.overflow !== "visible" || t.filter !== "none" || t.mask !== "none" || t.mask !== "none" || t.borderRadius !== "0px",
			view: 0 <= e.bottom && 0 <= e.right && e.top <= n.innerHeight && e.left <= n.innerWidth
		};
	}
	function ob(e) {
		return ab(e.getBoundingClientRect(), getComputedStyle(e), e);
	}
	function sb(e) {
		var t = e.getBoundingClientRect();
		t = new DOMRect(t.x + 2e4, t.y + 2e4, t.width, t.height);
		var n = getComputedStyle(e);
		return ab(t, n, e);
	}
	function cb(e) {
		return e.documentElement.clientHeight;
	}
	function lb(e) {
		this.addEventListener("load", e), this.addEventListener("error", e);
	}
	function ub(e, t) {
		this._scope = document.documentElement, this._selector = "::view-transition-" + e + "(" + t + ")";
	}
	function db(e) {
		return {
			name: e,
			group: new ub("group", e),
			imagePair: new ub("image-pair", e),
			old: new ub("old", e),
			new: new ub("new", e)
		};
	}
	function fb(e) {
		this._fragmentFiber = e, this._observers = this._eventListeners = null;
	}
	function pb(e, t, n, r) {
		return g(e).addEventListener(t, n, r), !1;
	}
	function mb(e, t, n, r) {
		return g(e).removeEventListener(t, n, r), !1;
	}
	function hb(e) {
		return e != null && typeof e != "boolean" && (!0 === e.once || e.signal instanceof AbortSignal) ? {
			capture: e.capture,
			passive: e.passive
		} : e;
	}
	function gb(e) {
		return e == null ? "c=0" : typeof e == "boolean" ? "c=" + (e ? "1" : "0") : "c=" + (e.capture ? "1" : "0");
	}
	function _b(e, t, n, r) {
		if (e.length === 0) return -1;
		r = gb(r);
		for (var i = 0; i < e.length; i++) {
			var a = e[i];
			if (a.type === t && a.listener === n && gb(a.optionsOrUseCapture) === r) return i;
		}
		return -1;
	}
	function vb(e, t) {
		return e.tag !== 6 && (e = g(e), function(e, t) {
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
		}(e, t));
	}
	function yb(e, t) {
		return t.push(e), !1;
	}
	function bb(e, t) {
		return e.tag === 6 ? !1 : (e = g(e)) === t || e.contains(t) ? (t.blur(), !0) : !1;
	}
	function xb(e, t) {
		return e.tag === 6 || (e = g(e), t.observe(e)), !1;
	}
	ub.prototype.animate = function(e, t) {
		return t = typeof t == "number" ? { duration: t } : C({}, t), t.pseudoElement = this._selector, this._scope.animate(e, t);
	}, ub.prototype.getAnimations = function() {
		for (var e = this._scope, t = this._selector, n = e.getAnimations({ subtree: !0 }), r = [], i = 0; i < n.length; i++) {
			var a = n[i].effect;
			a !== null && a.target === e && a.pseudoElement === t && r.push(n[i]);
		}
		return r;
	}, ub.prototype.getComputedStyle = function() {
		return getComputedStyle(this._scope, this._selector);
	}, fb.prototype.addEventListener = function(e, t, n) {
		var r = null, i = null;
		if (!(n != null && typeof n != "boolean" && (r = n.signal || null) !== null && r.aborted)) {
			this._eventListeners === null && (this._eventListeners = []);
			var a = this._eventListeners;
			if (_b(a, e, t, n) === -1) {
				var o = this, s = t;
				n != null && typeof n != "boolean" && !0 === n.once && (s = function(r) {
					o.removeEventListener(e, t, n), typeof t == "function" ? t.call(this, r) : t.handleEvent(r);
				}), r !== null && (i = o.removeEventListener.bind(o, e, t, n), r.addEventListener("abort", i, { once: !0 }), i = r.removeEventListener.bind(r, "abort", i)), r = hb(n), a.push({
					type: e,
					listener: t,
					optionsOrUseCapture: n,
					attachedListener: s,
					cleanup: i
				}), d(this._fragmentFiber.child, !1, pb, e, s, r);
			}
			this._eventListeners = a;
		}
	}, fb.prototype.removeEventListener = function(e, t, n) {
		var r = this._eventListeners;
		if (r !== null && (t = _b(r, e, t, n)) !== -1) {
			var i = r[t];
			n = i.attachedListener;
			var a = i.cleanup;
			i = hb(i.optionsOrUseCapture), d(this._fragmentFiber.child, !1, mb, e, n, i), r.splice(t, 1), a !== null && a();
		}
	}, fb.prototype.dispatchEvent = function(e) {
		var t = f(this._fragmentFiber);
		if (t === null) return !0;
		t = g(t);
		var n = this._eventListeners;
		if (n !== null && 0 < n.length || !e.bubbles) {
			var r = t.nodeType === 9 ? t.createComment("") : document.createTextNode("");
			if (n) for (var i = 0; i < n.length; i++) {
				var a = n[i];
				r.addEventListener(a.type, a.attachedListener, hb(a.optionsOrUseCapture));
			}
			if (t.appendChild(r), e = r.dispatchEvent(e), n) for (i = 0; i < n.length; i++) a = n[i], r.removeEventListener(a.type, a.attachedListener, hb(a.optionsOrUseCapture));
			return t.removeChild(r), e;
		}
		return t.dispatchEvent(e);
	}, fb.prototype.focus = function(e) {
		d(this._fragmentFiber.child, !0, vb, e, void 0, void 0);
	}, fb.prototype.focusLast = function(e) {
		var t = [];
		d(this._fragmentFiber.child, !0, yb, t, void 0, void 0);
		for (var n = t.length - 1; 0 <= n && !vb(t[n], e); n--);
	}, fb.prototype.blur = function() {
		var e = f(this._fragmentFiber);
		e !== null && (e = g(e), (e = h6(e).activeElement) !== null && d(this._fragmentFiber.child, !1, bb, e, void 0, void 0));
	}, fb.prototype.observeUsing = function(e) {
		this._observers === null && (this._observers = /* @__PURE__ */ new Set()), this._observers.add(e), d(this._fragmentFiber.child, !1, xb, e, void 0, void 0);
	}, fb.prototype.unobserveUsing = function(e) {
		var t = this._observers;
		if (t !== null && t.has(e)) {
			t.delete(e), d(this._fragmentFiber.child, !1, Sb, e, void 0, void 0);
			for (var n = t = 0; n < Cb.length; n++) {
				var r = Cb[n];
				r.fragmentInstance === this && r.observer === e ? e.unobserve(r.instance) : Cb[t++] = r;
			}
			Cb.length = t;
		}
	};
	function Sb(e, t) {
		return e.tag === 6 || (e = g(e), t.unobserve(e)), !1;
	}
	var Cb = [], wb = !1;
	function Tb(e, t) {
		if (e.tag === 6) {
			e = e.stateNode;
			var n = e.ownerDocument.createRange();
			n.selectNodeContents(e), t.push.apply(t, n.getClientRects());
		} else e = g(e), t.push.apply(t, e.getClientRects());
		return !1;
	}
	function Eb(e, t) {
		var n = e.ownerDocument.createRange();
		n.selectNodeContents(e), e = n.getBoundingClientRect(), window.scrollTo(window.scrollX + e.left, t ? window.scrollY + e.top : window.scrollY + e.bottom - window.innerHeight);
	}
	fb.prototype.getClientRects = function() {
		var e = [];
		return d(this._fragmentFiber.child, !1, Tb, e, void 0, void 0), e;
	}, fb.prototype.getRootNode = function(e) {
		var t = f(this._fragmentFiber);
		return t === null ? this : g(t).getRootNode(e);
	}, fb.prototype.compareDocumentPosition = function(e) {
		var t = f(this._fragmentFiber);
		if (t === null) return Node.DOCUMENT_POSITION_DISCONNECTED;
		var n = [];
		d(this._fragmentFiber.child, !1, yb, n, void 0, void 0);
		var r = g(t);
		if (n.length === 0) {
			if (n = r, p(this._fragmentFiber)) {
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
			return n === e ? i = Node.DOCUMENT_POSITION_CONTAINS : r & Node.DOCUMENT_POSITION_CONTAINED_BY && ((n = m(t)[1]) === null ? i = Node.DOCUMENT_POSITION_PRECEDING : (e = g(n).compareDocumentPosition(e), i = e === 0 || e & Node.DOCUMENT_POSITION_FOLLOWING ? Node.DOCUMENT_POSITION_FOLLOWING : Node.DOCUMENT_POSITION_PRECEDING)), i |= Node.DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC;
		}
		t = g(n[0]), i = g(n[n.length - 1]);
		var a = p(this._fragmentFiber) ? t.parentElement : r;
		if (a == null) return Node.DOCUMENT_POSITION_DISCONNECTED;
		r = a.compareDocumentPosition(t) & Node.DOCUMENT_POSITION_CONTAINED_BY, a = a.compareDocumentPosition(i) & Node.DOCUMENT_POSITION_CONTAINED_BY;
		var o = t.compareDocumentPosition(e), s = i.compareDocumentPosition(e), c = o & Node.DOCUMENT_POSITION_CONTAINED_BY || s & Node.DOCUMENT_POSITION_CONTAINED_BY;
		return s = r && a && o & Node.DOCUMENT_POSITION_FOLLOWING && s & Node.DOCUMENT_POSITION_PRECEDING, (t = r && t === e || a && i === e || c || s ? Node.DOCUMENT_POSITION_CONTAINED_BY : !r && t === e || !a && i === e ? Node.DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC : o) & Node.DOCUMENT_POSITION_DISCONNECTED || t & Node.DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC || function(e, t, n, r, i) {
			var a = tr(i);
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
					for (a = t, t = f(t); a !== null;) {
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
			return e & Node.DOCUMENT_POSITION_PRECEDING ? ((t = !!a) && !(t = a === n) && ((t = S(n, a, x)) === null ? t = !1 : (d(t, !0, y, a, n), a = _, _ = null, t = a !== null)), t) : e & Node.DOCUMENT_POSITION_FOLLOWING ? ((t = !!a) && !(t = a === r) && ((t = S(r, a, x)) === null ? t = !1 : (d(t, !0, b, a, r), a = _, v = _ = null, t = a !== null)), t) : !1;
		}(t, this._fragmentFiber, n[0], n[n.length - 1], e) ? t : Node.DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC;
	}, fb.prototype.scrollIntoView = function(e) {
		if (typeof e == "object") throw Error(a(566));
		var t = [];
		d(this._fragmentFiber.child, !1, yb, t, void 0, void 0);
		var n = !1 !== e;
		if (t.length === 0) {
			var r = m(this._fragmentFiber);
			if ((r = n ? r[1] || r[0] || f(this._fragmentFiber) : r[0] || r[1]) === null) return;
			if (r.tag === 6) {
				e = g(r), Eb(e, n);
				return;
			}
			if ((r = g(r)).nodeType !== 9) {
				if (r.nodeType === 11) {
					(n = "host" in r ? r.host : null) !== null && n.scrollIntoView(e);
					return;
				}
				r.scrollIntoView(e);
			}
		}
		for (r = n ? t.length - 1 : 0; r !== (n ? -1 : t.length);) {
			var i = t[r];
			i.tag === 6 ? (i = g(i), Eb(i, n)) : g(i).scrollIntoView(e), r += n ? -1 : 1;
		}
	};
	function e8(e, t) {
		return e = g(e), t8(e, t), !1;
	}
	function t8(e, t) {
		e.reactFragments ??= /* @__PURE__ */ new Set(), e.reactFragments.add(t);
	}
	function n8(e, t) {
		var n = t._eventListeners;
		if (n !== null) for (var r = 0; r < n.length; r++) {
			var i = n[r];
			e.addEventListener(i.type, i.attachedListener, hb(i.optionsOrUseCapture));
		}
		e.nodeType !== 3 && ((n = t._observers) !== null && n.forEach(function(n) {
			for (var r = 0, i = 0; i < Cb.length; i++) {
				var a = Cb[i];
				(a.fragmentInstance !== t || a.observer !== n || a.instance !== e) && (Cb[r++] = a);
			}
			Cb.length = r, n.observe(e);
		}), t8(e, t));
	}
	function r8(e, t) {
		var n = t._eventListeners;
		if (n !== null) for (var r = 0; r < n.length; r++) {
			var i = n[r];
			e.removeEventListener(i.type, i.attachedListener, hb(i.optionsOrUseCapture));
		}
		e.nodeType !== 3 && ((n = t._observers) !== null && n.forEach(function(n) {
			typeof n.rootMargin == "string" ? function(e, t, n) {
				Cb.push({
					fragmentInstance: e,
					observer: t,
					instance: n
				}), wb || (wb = !0, function(e) {
					w6(function() {
						w6(function(t) {
							return e(t);
						});
					});
				}(function() {
					wb = !1;
					var e = Cb;
					Cb = [];
					for (var t = 0; t < e.length; t++) {
						var n = e[t];
						n.observer.unobserve(n.instance);
					}
				}));
			}(t, n, e) : n.unobserve(e);
		}), e.reactFragments != null && e.reactFragments.delete(t));
	}
	function i8(e) {
		var t = e.firstChild;
		for (t && t.nodeType === 10 && (t = t.nextSibling); t;) {
			var n = t;
			switch (t = t.nextSibling, n.nodeName) {
				case "HTML":
				case "HEAD":
				case "BODY":
					i8(n), er(n);
					continue;
				case "SCRIPT":
				case "STYLE": continue;
				case "LINK": if (n.rel.toLowerCase() === "stylesheet") continue;
			}
			e.removeChild(n);
		}
	}
	function a8(e, t, n, r) {
		for (; e.nodeType === 1;) {
			var i = n;
			if (e.nodeName.toLowerCase() !== t.toLowerCase()) {
				if (!r && (e.nodeName !== "INPUT" || e.type !== "hidden")) break;
			} else if (!r) {
				if (t === "input" && e.type === "hidden") {
					var a = i.name == null ? null : "" + i.name;
					if (i.type === "hidden" && e.getAttribute("name") === a) return e;
				} else return e;
			} else if (!e[wn]) switch (t) {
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
			if ((e = d8(e.nextSibling)) === null) break;
		}
		return null;
	}
	function o8(e, t, n) {
		if (t === "") return null;
		for (; e.nodeType !== 3;) if ((e.nodeType !== 1 || e.nodeName !== "INPUT" || e.type !== "hidden") && !n || (e = d8(e.nextSibling)) === null) return null;
		return e;
	}
	function s8(e, t) {
		for (; e.nodeType !== 8;) if ((e.nodeType !== 1 || e.nodeName !== "INPUT" || e.type !== "hidden") && !t || (e = d8(e.nextSibling)) === null) return null;
		return e;
	}
	function c8(e) {
		return e.data === "$?" || e.data === "$~";
	}
	function l8(e) {
		return e.data === "$!" || e.data === "$?" && e.ownerDocument.readyState !== "loading";
	}
	function u8(e, t) {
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
	function d8(e) {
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
	var f8 = null;
	function p8(e) {
		e = e.nextSibling;
		for (var t = 0; e;) {
			if (e.nodeType === 8) {
				var n = e.data;
				if (n === "/$" || n === "/&") {
					if (t === 0) return d8(e.nextSibling);
					t--;
				} else n !== "$" && n !== "$!" && n !== "$?" && n !== "$~" && n !== "&" || t++;
			}
			e = e.nextSibling;
		}
		return null;
	}
	function m8(e) {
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
	function h8(e, t, n) {
		switch (t = h6(n), e) {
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
	function g8(e, t, n) {
		for (var r in n) {
			var i = n[r];
			n.hasOwnProperty(r) && i != null && $(e, t, r, null, u6, i);
		}
		n.dangerouslySetInnerHTML != null && (e.textContent = ""), e.onclick === ui && (e.onclick = null), er(e);
	}
	function _8(e) {
		for (var t = e.attributes; t.length;) e.removeAttributeNode(t[0]);
		er(e);
	}
	var v8 = /* @__PURE__ */ new Map(), y8 = /* @__PURE__ */ new Set();
	function b8(e) {
		if (typeof e.getRootNode == "function") {
			var t = e.getRootNode();
			if (t.nodeType === 9 || t.nodeType === 11) return t;
		}
		return e.nodeType === 9 ? e : e.ownerDocument;
	}
	var x8 = P.d;
	P.d = {
		f: function() {
			var e = x8.f(), t = T2();
			return e || t;
		},
		r: function(e) {
			var t = nr(e);
			t !== null && t.tag === 5 && t.type === "form" ? _h(t) : x8.r(e);
		},
		D: function(e) {
			x8.D(e), C8("dns-prefetch", e, null);
		},
		C: function(e, t) {
			x8.C(e, t), C8("preconnect", e, t);
		},
		L: function(e, t, n) {
			x8.L(e, t, n);
			var r = S8;
			if (r && e && t) {
				var i = "link[rel=\"preload\"][as=\"" + Sr(t) + "\"]";
				t === "image" && n && n.imageSrcSet ? (i += "[imagesrcset=\"" + Sr(n.imageSrcSet) + "\"]", typeof n.imageSizes == "string" && (i += "[imagesizes=\"" + Sr(n.imageSizes) + "\"]")) : i += "[href=\"" + Sr(e) + "\"]";
				var a = i;
				switch (t) {
					case "style":
						a = T8(e);
						break;
					case "script": a = nx(e);
				}
				if (!(v8.has(a) || (e = C({
					rel: "preload",
					href: t === "image" && n && n.imageSrcSet ? void 0 : e,
					as: t
				}, n), v8.set(a, e), r.querySelector(i) !== null || t === "style" && r.querySelector(E8(a)) || t === "script" && r.querySelector(rx(a))))) {
					var o = r.createElement("link");
					l6(o, "link", e), t === "style" && (o[En] = !0, o.onload = o.onerror = function() {
						ar(o);
					}), B(o), r.head.appendChild(o);
				}
			}
		},
		m: function(e, t) {
			x8.m(e, t);
			var n = S8;
			if (n && e) {
				var r = t && typeof t.as == "string" ? t.as : "script", i = "link[rel=\"modulepreload\"][as=\"" + Sr(r) + "\"][href=\"" + Sr(e) + "\"]", a = i;
				switch (r) {
					case "audioworklet":
					case "paintworklet":
					case "serviceworker":
					case "sharedworker":
					case "worker":
					case "script": a = nx(e);
				}
				if (!v8.has(a) && (e = C({
					rel: "modulepreload",
					href: e
				}, t), v8.set(a, e), n.querySelector(i) === null)) {
					switch (r) {
						case "audioworklet":
						case "paintworklet":
						case "serviceworker":
						case "sharedworker":
						case "worker":
						case "script": if (n.querySelector(rx(a))) return;
					}
					r = n.createElement("link"), l6(r, "link", e), B(r), n.head.appendChild(r);
				}
			}
		},
		X: function(e, t) {
			x8.X(e, t);
			var n = S8;
			if (n && e) {
				var r = ir(n).hoistableScripts, i = nx(e), a = r.get(i);
				a || ((a = n.querySelector(rx(i))) || (e = C({
					src: e,
					async: !0
				}, t), (t = v8.get(i)) && sx(e, t), a = n.createElement("script"), B(a), l6(a, "link", e), n.head.appendChild(a)), a = {
					type: "script",
					instance: a,
					count: 1,
					state: null
				}, r.set(i, a));
			}
		},
		S: function(e, t, n) {
			x8.S(e, t, n);
			var r = S8;
			if (r && e) {
				var i = ir(r).hoistableStyles, a = T8(e);
				t ||= "default";
				var o = i.get(a);
				if (!o) {
					var s = {
						loading: 0,
						preload: null
					};
					if (o = r.querySelector(E8(a))) s.loading = 5;
					else {
						e = C({
							rel: "stylesheet",
							href: e,
							"data-precedence": t
						}, n), (n = v8.get(a)) && ox(e, n);
						var c = o = r.createElement("link");
						B(c), l6(c, "link", e), c._p = new Promise(function(e, t) {
							c.onload = e, c.onerror = t;
						}), c.addEventListener("load", function() {
							s.loading |= 1;
						}), c.addEventListener("error", function() {
							s.loading |= 2;
						}), s.loading |= 4, ax(o, t, r);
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
			x8.M(e, t);
			var n = S8;
			if (n && e) {
				var r = ir(n).hoistableScripts, i = nx(e), a = r.get(i);
				a || ((a = n.querySelector(rx(i))) || (e = C({
					src: e,
					async: !0,
					type: "module"
				}, t), (t = v8.get(i)) && sx(e, t), a = n.createElement("script"), B(a), l6(a, "link", e), n.head.appendChild(a)), a = {
					type: "script",
					instance: a,
					count: 1,
					state: null
				}, r.set(i, a));
			}
		}
	};
	var S8 = typeof document > "u" ? null : document;
	function C8(e, t, n) {
		var r = S8;
		if (r && typeof t == "string" && t) {
			var i = Sr(t);
			i = "link[rel=\"" + e + "\"][href=\"" + i + "\"]", typeof n == "string" && (i += "[crossorigin=\"" + n + "\"]"), y8.has(i) || (y8.add(i), e = {
				rel: e,
				crossOrigin: n,
				href: t
			}, r.querySelector(i) === null && (t = r.createElement("link"), l6(t, "link", e), B(t), r.head.appendChild(t)));
		}
	}
	function w8(e, t, n, r) {
		var i = (i = xe.current) ? b8(i) : null;
		if (!i) throw Error(a(446));
		switch (e) {
			case "meta":
			case "title": return null;
			case "style": return typeof n.precedence == "string" && typeof n.href == "string" ? (n = T8(n.href), t = ir(i).hoistableStyles, (r = t.get(n)) || (r = {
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
					e = T8(n.href);
					var o = ir(i).hoistableStyles, s = o.get(e);
					if (s || (i = i.ownerDocument || i, s = {
						type: "stylesheet",
						instance: null,
						count: 0,
						state: {
							loading: 0,
							preload: null
						}
					}, o.set(e, s), (o = i.querySelector(E8(e))) ? o._p || (s.instance = o, s.state.loading = 5) : ((o = v8.get(e)) || (o = {
						rel: "preload",
						as: "style",
						href: n.href,
						crossOrigin: n.crossOrigin,
						integrity: n.integrity,
						media: n.media,
						hrefLang: n.hrefLang,
						referrerPolicy: n.referrerPolicy
					}, v8.set(e, o)), tx(i, e, o, s.state))), t && r === null) throw Error(a(528, ""));
					return s;
				}
				if (t && r !== null) throw Error(a(529, ""));
				return null;
			case "script": return t = n.async, typeof (n = n.src) == "string" && t && typeof t != "function" && typeof t != "symbol" ? (n = nx(n), t = ir(i).hoistableScripts, (r = t.get(n)) || (r = {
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
	function T8(e) {
		return "href=\"" + Sr(e) + "\"";
	}
	function E8(e) {
		return "link[rel=\"stylesheet\"][" + e + "]";
	}
	function ex(e) {
		return C({}, e, {
			"data-precedence": e.precedence,
			precedence: null
		});
	}
	function tx(e, t, n, r) {
		if (t = e.querySelector("link[rel=\"preload\"][as=\"style\"][" + t + "]")) {
			if (!0 !== t[En]) {
				r.loading = 1;
				return;
			}
		} else t = e.createElement("link"), t[En] = !0, t.onload = t.onerror = ar.bind(null, t), l6(t, "link", n), B(t), e.head.appendChild(t);
		r.preload = t, t.addEventListener("load", function() {
			return r.loading |= 1;
		}), t.addEventListener("error", function() {
			return r.loading |= 2;
		});
	}
	function nx(e) {
		return "[src=\"" + Sr(e) + "\"]";
	}
	function rx(e) {
		return "script[async]" + e;
	}
	function ix(e, t, n) {
		if (t.count++, t.instance === null) switch (t.type) {
			case "style":
				var r = e.querySelector("style[data-href~=\"" + Sr(n.href) + "\"]");
				if (r) return t.instance = r, B(r), r;
				var i = C({}, n, {
					"data-href": n.href,
					"data-precedence": n.precedence,
					href: null,
					precedence: null
				});
				return r = (e.ownerDocument || e).createElement("style"), B(r), l6(r, "style", i), ax(r, n.precedence, e), t.instance = r;
			case "stylesheet":
				i = T8(n.href);
				var o = e.querySelector(E8(i));
				if (o) return t.state.loading |= 4, t.instance = o, B(o), o;
				r = ex(n), (i = v8.get(i)) && ox(r, i), o = (e.ownerDocument || e).createElement("link"), B(o);
				var s = o;
				return s._p = new Promise(function(e, t) {
					s.onload = e, s.onerror = t;
				}), l6(o, "link", r), t.state.loading |= 4, ax(o, n.precedence, e), t.instance = o;
			case "script": return o = nx(n.src), (i = e.querySelector(rx(o))) ? (t.instance = i, B(i), i) : (r = n, (i = v8.get(o)) && (r = C({}, n), sx(r, i)), e = e.ownerDocument || e, i = e.createElement("script"), B(i), l6(i, "link", r), e.head.appendChild(i), t.instance = i);
			case "void": return null;
			default: throw Error(a(443, t.type));
		}
		else t.type === "stylesheet" && !(t.state.loading & 4) && (r = t.instance, t.state.loading |= 4, ax(r, n.precedence, e));
		return t.instance;
	}
	function ax(e, t, n) {
		for (var r = n.querySelectorAll("link[rel=\"stylesheet\"][data-precedence],style[data-precedence]"), i = r.length ? r[r.length - 1] : null, a = i, o = 0; o < r.length; o++) {
			var s = r[o];
			if (s.dataset.precedence === t) a = s;
			else if (a !== i) break;
		}
		a ? a.parentNode.insertBefore(e, a.nextSibling) : (t = n.nodeType === 9 ? n.head : n).insertBefore(e, t.firstChild);
	}
	function ox(e, t) {
		e.crossOrigin ??= t.crossOrigin, e.referrerPolicy ??= t.referrerPolicy, e.title ??= t.title;
	}
	function sx(e, t) {
		e.crossOrigin ??= t.crossOrigin, e.referrerPolicy ??= t.referrerPolicy, e.integrity ??= t.integrity;
	}
	var cx = null;
	function lx(e, t, n) {
		if (cx === null) {
			var r = /* @__PURE__ */ new Map(), i = cx = /* @__PURE__ */ new Map();
			i.set(n, r);
		} else i = cx, (r = i.get(n)) || (r = /* @__PURE__ */ new Map(), i.set(n, r));
		if (r.has(e)) return r;
		for (r.set(e, null), n = n.getElementsByTagName(e), i = 0; i < n.length; i++) {
			var a = n[i];
			if (!(a[wn] || a[gn] || e === "link" && a.getAttribute("rel") === "stylesheet") && a.namespaceURI !== "http://www.w3.org/2000/svg") {
				var o = a.getAttribute(t) || "";
				o = e + o;
				var s = r.get(o);
				s ? s.push(a) : r.set(o, [a]);
			}
		}
		return r;
	}
	function ux(e, t, n) {
		(e = e.ownerDocument || e).head.insertBefore(n, t === "title" ? e.querySelector("head > title") : null);
	}
	function dx(e, t) {
		return e === "img" && t.src != null && t.src !== "" && t.onLoad == null && t.loading !== "lazy";
	}
	function fx(e) {
		return !(e.type === "stylesheet" && !(e.state.loading & 3));
	}
	function px(e) {
		return (e.width || 100) * (e.height || 100) * (typeof devicePixelRatio == "number" ? devicePixelRatio : 1) * .25;
	}
	function mx(e, t) {
		typeof t.decode == "function" && (e.imgCount++, t.complete || (e.imgBytes += px(t), e.suspenseyImages.push(t)), e = yx.bind(e), t.decode().then(e, e));
	}
	function hx(e, t, n, r) {
		if (n.type === "stylesheet" && (typeof r.media != "string" || !1 !== matchMedia(r.media).matches) && !(n.state.loading & 4)) {
			if (n.instance === null) {
				var i = T8(r.href), a = t.querySelector(E8(i));
				if (a) {
					typeof (t = a._p) == "object" && t && typeof t.then == "function" && (e.count++, e = vx.bind(e), t.then(e, e)), n.state.loading |= 4, n.instance = a, B(a);
					return;
				}
				a = t.ownerDocument || t, r = ex(r), (i = v8.get(i)) && ox(r, i), a = a.createElement("link"), B(a);
				var o = a;
				o._p = new Promise(function(e, t) {
					o.onload = e, o.onerror = t;
				}), l6(a, "link", r), n.instance = a;
			}
			e.stylesheets === null && (e.stylesheets = /* @__PURE__ */ new Map()), e.stylesheets.set(n, t), (t = n.state.preload) && !(n.state.loading & 3) && (e.count++, n = vx.bind(e), t.addEventListener("load", n), t.addEventListener("error", n));
		}
	}
	var gx = 0;
	function _x(e) {
		if (e.count === 0 && (e.imgCount === 0 || !e.waitingForImages)) {
			if (e.stylesheets) xx(e, e.stylesheets);
			else if (e.unsuspend) {
				var t = e.unsuspend;
				e.unsuspend = null, t();
			}
		}
	}
	function vx() {
		this.count--, _x(this);
	}
	function yx() {
		this.imgCount--, _x(this);
	}
	var bx = null;
	function xx(e, t) {
		e.stylesheets = null, e.unsuspend !== null && (e.count++, bx = /* @__PURE__ */ new Map(), t.forEach(Sx, e), bx = null, vx.call(e));
	}
	function Sx(e, t) {
		if (!(t.state.loading & 4)) {
			var n = bx.get(e);
			if (n) var r = n.get(null);
			else {
				n = /* @__PURE__ */ new Map(), bx.set(e, n);
				for (var i = e.querySelectorAll("link[data-precedence],style[data-precedence]"), a = 0; a < i.length; a++) {
					var o = i[a];
					(o.nodeName === "LINK" || o.getAttribute("media") !== "not all") && (n.set(o.dataset.precedence, o), r = o);
				}
				r && n.set(null, r);
			}
			i = t.instance, o = i.getAttribute("data-precedence"), (a = n.get(o) || r) === r && n.set(null, i), n.set(o, i), this.count++, r = vx.bind(this), i.addEventListener("load", r), i.addEventListener("error", r), a ? a.parentNode.insertBefore(i, a.nextSibling) : (e = e.nodeType === 9 ? e.head : e).insertBefore(i, e.firstChild), t.state.loading |= 4;
		}
	}
	var Cx = {
		$$typeof: A,
		Provider: null,
		Consumer: null,
		_currentValue: me,
		_currentValue2: me,
		_threadCount: 0
	};
	function wx(e, t, n, r, i, a, o, s, c) {
		this.tag = 1, this.containerInfo = e, this.pingCache = this.current = this.pendingChildren = null, this.timeoutHandle = -1, this.callbackNode = this.next = this.pendingContext = this.context = this.cancelPendingCommit = null, this.callbackPriority = 0, this.expirationTimes = on(-1), this.entangledLanes = this.shellSuspendCounter = this.errorRecoveryDisabledLanes = this.expiredLanes = this.warmLanes = this.pingedLanes = this.suspendedLanes = this.pendingLanes = 0, this.entanglements = on(0), this.hiddenUpdates = on(null), this.identifierPrefix = r, this.onUncaughtError = i, this.onCaughtError = a, this.onRecoverableError = o, this.pooledCache = null, this.pooledCacheLanes = 0, this.formState = c, this.transitionTypes = null, this.incompleteTransitions = /* @__PURE__ */ new Map();
	}
	function Tx(e, t, n, r, i, a) {
		i = function(e) {
			return e ? e = bc : bc;
		}(i), r.context === null ? r.context = i : r.pendingContext = i, r = af(t), r.payload = { element: n }, (a = a === void 0 ? null : a) !== null && (r.callback = a), (n = of(e, r, t)) !== null && (b2(n, e, t), sf(n, e, t));
	}
	function Ex(e, t) {
		if ((e = e.memoizedState) !== null && e.dehydrated !== null) {
			var n = e.retryLane;
			e.retryLane = n !== 0 && n < t ? n : t;
		}
	}
	function e5(e, t) {
		Ex(e, t), (e = e.alternate) && Ex(e, t);
	}
	function t5(e) {
		if (e.tag === 13 || e.tag === 31) {
			var t = _c(e, 67108864);
			t !== null && b2(t, e, 67108864), e5(e, 67108864);
		}
	}
	function n5(e) {
		if (e.tag === 13 || e.tag === 31) {
			var t = _2();
			t = dn(t);
			var n = _c(e, t);
			n !== null && b2(n, e, t), e5(e, t);
		}
	}
	var r5 = !0;
	function i5(e, t, n, r) {
		var i = N.T;
		N.T = null;
		var a = P.p;
		try {
			P.p = 2, o5(e, t, n, r);
		} finally {
			P.p = a, N.T = i;
		}
	}
	function a5(e, t, n, r) {
		var i = N.T;
		N.T = null;
		var a = P.p;
		try {
			P.p = 8, o5(e, t, n, r);
		} finally {
			P.p = a, N.T = i;
		}
	}
	function o5(e, t, n, r) {
		if (r5) {
			var i = s5(r);
			if (i === null) E3(e, t, r, c5, n), y5(e, r);
			else if (function(e, t, n, r, i) {
				switch (t) {
					case "focusin": return f5 = b5(f5, e, t, n, r, i), !0;
					case "dragenter": return p5 = b5(p5, e, t, n, r, i), !0;
					case "mouseover": return m5 = b5(m5, e, t, n, r, i), !0;
					case "pointerover":
						var a = i.pointerId;
						return h5.set(a, b5(h5.get(a) || null, e, t, n, r, i)), !0;
					case "gotpointercapture": return a = i.pointerId, g5.set(a, b5(g5.get(a) || null, e, t, n, r, i)), !0;
				}
				return !1;
			}(i, e, t, n, r)) r.stopPropagation();
			else if (y5(e, r), t & 4 && -1 < v5.indexOf(e)) {
				for (; i !== null;) {
					var a = nr(i);
					if (a !== null) switch (a.tag) {
						case 3:
							if ((a = a.stateNode).current.memoizedState.isDehydrated) {
								var o = z(a.pendingLanes);
								if (o !== 0) {
									var s = a;
									for (s.pendingLanes |= 2, s.entangledLanes |= 2; o;) {
										var c = 1 << 31 - R(o);
										s.entanglements[1] |= c, o &= ~c;
									}
									c3(a), !(K & 6) && (n2 = dt() + 500, l3(0, !1));
								}
							}
							break;
						case 31:
						case 13: (s = _c(a, 2)) !== null && b2(s, a, 2), T2(), e5(a, 2);
					}
					if ((a = s5(r)) === null && E3(e, t, r, c5, n), a === i) break;
					i = a;
				}
				i !== null && r.stopPropagation();
			} else E3(e, t, r, null, n);
		}
	}
	function s5(e) {
		return e = fi(e), l5(e);
	}
	var c5 = null;
	function l5(e) {
		if (c5 = null, (e = tr(e)) !== null) {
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
		return c5 = e, null;
	}
	function u5(e) {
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
	var d5 = !1, f5 = null, p5 = null, m5 = null, h5 = /* @__PURE__ */ new Map(), g5 = /* @__PURE__ */ new Map(), _5 = [], v5 = "mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");
	function y5(e, t) {
		switch (e) {
			case "focusin":
			case "focusout":
				f5 = null;
				break;
			case "dragenter":
			case "dragleave":
				p5 = null;
				break;
			case "mouseover":
			case "mouseout":
				m5 = null;
				break;
			case "pointerover":
			case "pointerout":
				h5.delete(t.pointerId);
				break;
			case "gotpointercapture":
			case "lostpointercapture": g5.delete(t.pointerId);
		}
	}
	function b5(e, t, n, r, i, a) {
		return e === null || e.nativeEvent !== a ? (e = {
			blockedOn: t,
			domEventName: n,
			eventSystemFlags: r,
			nativeEvent: a,
			targetContainers: [i]
		}, t !== null && (t = nr(t)) !== null && t5(t)) : (e.eventSystemFlags |= r, t = e.targetContainers, i !== null && t.indexOf(i) === -1 && t.push(i)), e;
	}
	function x5(e) {
		var t = tr(e.target);
		if (t !== null) {
			var n = o(t);
			if (n !== null) {
				if ((t = n.tag) === 13) {
					if ((t = s(n)) !== null) {
						e.blockedOn = t, mn(e.priority, function() {
							n5(n);
						});
						return;
					}
				} else if (t === 31) {
					if ((t = c(n)) !== null) {
						e.blockedOn = t, mn(e.priority, function() {
							n5(n);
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
	function S5(e) {
		if (e.blockedOn !== null) return !1;
		for (var t = e.targetContainers; 0 < t.length;) {
			var n = s5(e.nativeEvent);
			if (n === null) {
				n = e.nativeEvent;
				var r = new n.constructor(n.type, n);
				di = r, n.target.dispatchEvent(r), di = null;
			} else return (t = nr(n)) !== null && t5(t), e.blockedOn = n, !1;
			t.shift();
		}
		return !0;
	}
	function C5(e, t, n) {
		S5(e) && n.delete(t);
	}
	function w5() {
		d5 = !1, f5 !== null && S5(f5) && (f5 = null), p5 !== null && S5(p5) && (p5 = null), m5 !== null && S5(m5) && (m5 = null), h5.forEach(C5), g5.forEach(C5);
	}
	function T5(e, n) {
		e.blockedOn === n && (e.blockedOn = null, d5 || (d5 = !0, t.unstable_scheduleCallback(t.unstable_NormalPriority, w5)));
	}
	var E5 = null;
	function e7(e) {
		E5 !== e && (E5 = e, t.unstable_scheduleCallback(t.unstable_NormalPriority, function() {
			E5 === e && (E5 = null);
			for (var t = 0; t < e.length; t += 3) {
				var n = e[t], r = e[t + 1], i = e[t + 2];
				if (typeof r != "function") {
					if (l5(r || n) === null) continue;
					break;
				}
				var a = nr(n);
				a !== null && (e.splice(t, 3), t -= 3, hh(a, {
					pending: !0,
					data: i,
					method: n.method,
					action: r
				}, r, i));
			}
		}));
	}
	function t7(e) {
		function t(t) {
			return T5(t, e);
		}
		f5 !== null && T5(f5, e), p5 !== null && T5(p5, e), m5 !== null && T5(m5, e), h5.forEach(t), g5.forEach(t);
		for (var n = 0; n < _5.length; n++) {
			var r = _5[n];
			r.blockedOn === e && (r.blockedOn = null);
		}
		for (; 0 < _5.length && (n = _5[0]).blockedOn === null;) x5(n), n.blockedOn === null && _5.shift();
		if ((n = (e.ownerDocument || e).$$reactFormReplay) != null) for (r = 0; r < n.length; r += 3) {
			var i = n[r], a = n[r + 1], o = i[_n] || null;
			if (typeof a == "function") o || e7(n);
			else if (o) {
				var s = null;
				if (a && a.hasAttribute("formAction")) {
					if (i = a, o = a[_n] || null) s = o.formAction;
					else if (l5(i) !== null) continue;
				} else s = o.action;
				typeof s == "function" ? n[r + 1] = s : (n.splice(r, 3), r -= 3), e7(n);
			}
		}
	}
	function n7() {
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
	function r7(e) {
		this._internalRoot = e;
	}
	function i7(e) {
		this._internalRoot = e;
	}
	i7.prototype.render = r7.prototype.render = function(e) {
		var t = this._internalRoot;
		if (t === null) throw Error(a(409));
		Tx(t.current, _2(), e, t, null, null);
	}, i7.prototype.unmount = r7.prototype.unmount = function() {
		var e = this._internalRoot;
		if (e !== null) {
			this._internalRoot = null;
			var t = e.containerInfo;
			Tx(e.current, 2, null, e, null, null), T2(), t[vn] = null;
		}
	}, i7.prototype.unstable_scheduleHydration = function(e) {
		if (e) {
			var t = pn();
			e = {
				blockedOn: null,
				target: e,
				priority: t
			};
			for (var n = 0; n < _5.length && t !== 0 && t < _5[n].priority; n++);
			_5.splice(n, 0, e), n === 0 && x5(e);
		}
	};
	var a7 = r.version;
	if (a7 !== "19.3.1") throw Error(a(527, a7, "19.3.1"));
	P.findDOMNode = function(e) {
		var t = e._reactInternals;
		if (t === void 0) throw typeof e.render == "function" ? Error(a(188)) : (e = Object.keys(e).join(","), Error(a(268, e)));
		return e = function(e) {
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
		}(t), e = e === null ? null : u(e), e = e === null ? null : e.stateNode;
	};
	var o7 = {
		bundleType: 0,
		version: "19.3.1",
		rendererPackageName: "react-dom",
		currentDispatcherRef: N,
		reconcilerVersion: "19.3.1"
	};
	if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ < "u") {
		var s7 = __REACT_DEVTOOLS_GLOBAL_HOOK__;
		if (!s7.isDisabled && s7.supportsFiber) try {
			bt = s7.inject(o7), L = s7;
		} catch {}
	}
	e.createRoot = function(e, t) {
		if (!e || e.nodeType !== 1 && e.nodeType !== 9 && e.nodeType !== 11) throw Error(a(299));
		var n = !1, r = "", i = dg, o = fg, s = pg;
		return t != null && (!0 === t.unstable_strictMode && (n = !0), t.identifierPrefix !== void 0 && (r = t.identifierPrefix), t.onUncaughtError !== void 0 && (i = t.onUncaughtError), t.onCaughtError !== void 0 && (o = t.onCaughtError), t.onRecoverableError !== void 0 && (s = t.onRecoverableError)), t = function(e, t, n, r, i, a, o, s, c, l, u, d) {
			return e = new wx(e, t, n, o, c, l, u, d, s), t = 1, !0 === a && (t |= 24), a = Sc(3, null, null, t), e.current = a, a.stateNode = e, t = Su(), t.refCount++, e.pooledCache = t, t.refCount++, a.memoizedState = {
				element: r,
				isDehydrated: n,
				cache: t
			}, nf(a), e;
		}(e, 1, !1, null, null, n, r, null, i, o, s, n7), e[vn] = t.current, w3(e), new r7(t);
	};
})), 
// src/styles.css
er = (/* @__PURE__ */ e(((e, t) => {
	function n() {
		if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ < "u" && typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE == "function") try {
			__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(n);
		} catch (e) {
			console.error(e);
		}
	}
	n(), t.exports = En();
})))();
function tr(e) {
	return e.map((e) => e.text).join("\n");
}
var nr = r.memo(function({ lines: e, numbers: t, last: n, active: r }) {
	if (r) {
		let t = e.indexOf(r);
		return /* @__PURE__ */ v.jsxs("span", { children: [
			t > 0 && tr(e.slice(0, t)) + "\n",
			/* @__PURE__ */ v.jsx("mark", { children: r.text }),
			t < e.length - 1 && "\n" + tr(e.slice(t + 1)),
			!n && "\n"
		] });
	}
	let i = t ? e.map((e) => e.number).join("\n") : tr(e);
	return /* @__PURE__ */ v.jsx("span", { children: n ? i : i + "\n" });
}, (e, t) => e.numbers === t.numbers && e.last === t.last && e.active === t.active && e.lines.length === t.lines.length && e.lines.every((e, n) => e === t.lines[n]));
function rr({ config: e, transport: t, onBack: n }) {
	let [i, o] = r.useState([]), [s, c] = r.useState(e.tail ?? 1e3), [l, u] = r.useState(""), [f, p] = r.useState(!1), [m, h] = r.useState(), [g, _] = r.useState(!0), [y, b] = r.useState(null), [x, S] = r.useState(null), [C, w] = r.useState(!1), [T, E] = r.useState("connecting"), [D, O] = r.useState(""), [ee, k] = r.useState(0), [te, ne] = r.useState(null), ie = r.useRef([]), ae = r.useRef(0), M = r.useRef(null), oe = r.useRef(null), se = e.appId || "";
	function ce() {
		M.current !== null && cancelAnimationFrame(M.current), M.current = null, ie.current = [], ae.current = 0, o([]), h(void 0), b(null), S(null);
	}
	r.useEffect(() => {
		if (ce(), E("connecting"), O(""), ne(null), !se || !e.namespace) {
			E("error"), O("An application and namespace are required to view driver logs.");
			return;
		}
		let n = !0, r = !1, i = !1, a;
		function c() {
			if (M.current = null, !n) return;
			let e = ie.current, t = e.length === 1e4 ? ae.current % 1e4 : 0;
			o(t ? e.slice(t).concat(e.slice(0, t)) : e.slice());
		}
		function l() {
			n && (i = !0, E("live"), O(""));
		}
		function u(e) {
			if (!n) return;
			let t = typeof e.data == "string" ? e.data : String(e.data), r = t.split(/\r?\n/);
			t.endsWith("\n") && r.pop();
			for (let e of r) {
				let t = ae.current % 1e4;
				ie.current[t] = {
					number: ++ae.current,
					text: e
				};
			}
			M.current === null && (M.current = requestAnimationFrame(c));
		}
		function f() {
			n && (r = !0, E("error"), O("The log connection failed. Check your connection and try reconnecting."));
		}
		function p(e) {
			n && (e.code === 1008 ? (E("error"), O("Logs are unavailable for this application, or you do not have access.")) : e.code === 1011 || e.code !== 1e3 && e.code !== 1005 ? (E("error"), O(i ? "The log stream was interrupted. Reconnect to try again." : "The log stream could not be opened. The logs may be unavailable, you may not have access, or the service may be unreachable.")) : r || (E("closed"), O("The log stream has ended. Reconnect to load the latest available logs.")), M.current !== null && (cancelAnimationFrame(M.current), c()));
		}
		try {
			a = t.openLogs(e.namespace, se, s, e.driverUid);
		} catch (e) {
			E("error"), O(d(e));
			return;
		}
		return a.addEventListener("open", l), a.addEventListener("message", u), a.addEventListener("error", f), a.addEventListener("close", p), () => {
			n = !1, a.removeEventListener("open", l), a.removeEventListener("message", u), a.removeEventListener("error", f), a.removeEventListener("close", p), M.current !== null && cancelAnimationFrame(M.current), M.current = null, a.close();
		};
	}, [
		se,
		e.namespace,
		e.driverUid,
		s,
		ee,
		t
	]);
	let le = i.at(-1)?.number ?? 0, ue = le - i.length, de = y?.lines ?? i, { visible: fe, matches: pe } = r.useMemo(() => function(e, t, n) {
		let r = [];
		if (!t) return {
			matches: r,
			visible: e
		};
		let i = t.toLowerCase(), a = [], o = 0;
		for (let t = 0; t < e.length; t++) if (e[t].text.toLowerCase().includes(i) && (r.push(e[t]), n)) for (o = Math.max(o, t - 2); o <= t + 2 && o < e.length;) a.push(e[o++]);
		return {
			matches: r,
			visible: n ? a : r
		};
	}(de, l, f), [
		de,
		l,
		f
	]), N = m === void 0 ? -1 : pe.findIndex((e) => e.number === m), P = pe[N], { text: me, numbers: he } = r.useMemo(() => function(e, t) {
		let n = [];
		for (let t of e) {
			let e = Math.floor((t.number - 1) / 128), r = n.at(-1);
			r?.id === e ? r.lines.push(t) : n.push({
				id: e,
				lines: [t]
			});
		}
		let r = t && Math.floor((t.number - 1) / 128), i = (e) => n.map((i, a) => /* @__PURE__ */ v.jsx(nr, {
			lines: i.lines,
			last: a === n.length - 1,
			numbers: e,
			active: !e && i.id === r ? t : void 0
		}, i.id));
		return {
			numbers: i(!0),
			text: i(!1)
		};
	}(fe, P), [fe, P]);
	function ge() {
		let e = oe.current, t = e?.querySelector("mark");
		if (!e || !t) return;
		let n = t.getBoundingClientRect();
		e.scrollTop += n.top - e.getBoundingClientRect().top - Math.max(0, (e.clientHeight - n.height) / 2), e.scrollLeft = 0;
	}
	function _e(e) {
		if (!pe.length) return;
		let t = pe[((N === -1 && e === -1 ? 0 : N) + e + pe.length) % pe.length];
		y || _(!1), t === P ? ge() : h(t.number);
	}
	r.useLayoutEffect(() => {
		P && ge();
	}, [
		P,
		f,
		C
	]), r.useLayoutEffect(() => {
		g && !y && oe.current && (oe.current.scrollTop = oe.current.scrollHeight);
	}, [
		fe,
		g,
		y,
		C
	]);
	async function ve() {
		try {
			await navigator.clipboard.writeText(tr(fe)), ne(`${fe.length.toLocaleString()} visible log lines copied.`);
		} catch {
			ne("Copy is unavailable in this browser. You can download the logs instead.");
		}
	}
	let F = [.../* @__PURE__ */ new Set([
		100,
		1e3,
		5e3,
		1e4,
		-1,
		s
	])], ye = a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(e.namespace)}`);
	return /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
		e.embedded ? /* @__PURE__ */ v.jsxs("button", {
			className: "back-link",
			onClick: n,
			children: [/* @__PURE__ */ v.jsx(A, { name: "back" }), "Applications"]
		}) : /* @__PURE__ */ v.jsxs("a", {
			className: "back-link",
			href: ye,
			children: [/* @__PURE__ */ v.jsx(A, { name: "back" }), "Applications"]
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
						/* @__PURE__ */ v.jsx("span", { children: se || "No application selected" }),
						/* @__PURE__ */ v.jsx("span", {
							className: "identity-divider",
							children: "/"
						}),
						/* @__PURE__ */ v.jsx("span", { children: e.namespace })
					]
				})
			] }), /* @__PURE__ */ v.jsxs("span", {
				className: `connection-badge connection-${T}`,
				role: "status",
				children: [/* @__PURE__ */ v.jsx("span", { className: "status-dot" }), T === "live" ? "Live stream" : T === "connecting" ? "Connecting" : T === "closed" ? "Stream ended" : "Disconnected"]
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
						onChange: (e) => c(Number(e.target.value)),
						children: F.map((e) => /* @__PURE__ */ v.jsx("option", {
							value: e,
							children: e <= 0 ? "All available" : e.toLocaleString()
						}, e))
					})]
				}), /* @__PURE__ */ v.jsxs("button", {
					className: `button button-secondary ${g ? "" : "button-active"}`,
					onClick: () => {
						g || h(void 0), _((e) => !e);
					},
					"aria-pressed": !g,
					children: [/* @__PURE__ */ v.jsx(A, { name: g ? "pause" : "play" }), g ? "Pause auto-scroll" : "Resume auto-scroll"]
				})]
			}), /* @__PURE__ */ v.jsxs("div", {
				className: "log-controls-group",
				children: [
					/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						"aria-pressed": !!y,
						onClick: () => {
							y && g && h(void 0), b(y ? null : {
								lines: i,
								lastNumber: le,
								dropped: ue
							});
						},
						children: y ? "Return to live output" : "Freeze reading view"
					}),
					/* @__PURE__ */ v.jsxs("button", {
						className: "button button-secondary",
						onClick: () => k((e) => e + 1),
						disabled: T === "connecting",
						children: [/* @__PURE__ */ v.jsx(A, { name: "refresh" }), "Reconnect"]
					}),
					/* @__PURE__ */ v.jsxs("button", {
						className: "button button-secondary",
						onClick: () => void ve(),
						disabled: !fe.length,
						children: [/* @__PURE__ */ v.jsx(A, { name: "copy" }), "Copy visible"]
					}),
					/* @__PURE__ */ v.jsxs("button", {
						className: "button button-secondary",
						onClick: function() {
							j(tr(i), `${se.replace(/[^a-zA-Z0-9_.-]/g, "_") || "application"}.log`);
						},
						disabled: !i.length,
						children: [/* @__PURE__ */ v.jsx(A, { name: "download" }), "Download live buffer"]
					}),
					/* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						disabled: !fe.length,
						onClick: () => S(tr(fe)),
						children: "Prepare excerpt"
					})
				]
			})]
		}),
		y && /* @__PURE__ */ v.jsxs("p", {
			className: "notice notice-info",
			children: [
				"Reading view frozen.",
				" ",
				(le - y.lastNumber).toLocaleString(),
				" new lines received · ",
				(ue - y.dropped).toLocaleString(),
				" live-buffer lines discarded since freezing. Search and Copy visible use this snapshot."
			]
		}),
		D && /* @__PURE__ */ v.jsxs("div", {
			className: `notice ${T === "error" ? "notice-warning" : "notice-info"}`,
			role: T === "error" ? "alert" : "status",
			children: [/* @__PURE__ */ v.jsx(A, { name: T === "error" ? "alert" : "check" }), /* @__PURE__ */ v.jsx("span", { children: D })]
		}),
		te && /* @__PURE__ */ v.jsxs("div", {
			className: "notice notice-info",
			role: "status",
			children: [/* @__PURE__ */ v.jsx("span", { children: te }), /* @__PURE__ */ v.jsx("button", {
				className: "icon-button",
				"aria-label": "Dismiss notification",
				onClick: () => ne(null),
				children: /* @__PURE__ */ v.jsx(A, { name: "close" })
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
							/* @__PURE__ */ v.jsx(A, { name: "terminal" }),
							/* @__PURE__ */ v.jsx("span", { children: "Driver logs" }),
							/* @__PURE__ */ v.jsx("span", { className: "terminal-dot" })
						]
					}), /* @__PURE__ */ v.jsxs("div", {
						className: "log-search-controls",
						children: [
							/* @__PURE__ */ v.jsxs("label", {
								className: "search-field log-search",
								children: [
									/* @__PURE__ */ v.jsx(A, { name: "search" }),
									/* @__PURE__ */ v.jsx("span", {
										className: "sr-only",
										children: "Search logs"
									}),
									/* @__PURE__ */ v.jsx("input", {
										type: "search",
										placeholder: "Find in logs…",
										value: l,
										onChange: (e) => {
											h(void 0), u(e.target.value);
										},
										onKeyDown: (e) => {
											e.key === "Enter" && !e.nativeEvent.isComposing && (e.preventDefault(), _e(e.shiftKey ? -1 : 1));
										}
									})
								]
							}),
							/* @__PURE__ */ v.jsxs("label", {
								className: "wrap-control",
								children: [/* @__PURE__ */ v.jsx("input", {
									type: "checkbox",
									checked: C,
									onChange: (e) => w(e.target.checked)
								}), "Wrap lines"]
							}),
							/* @__PURE__ */ v.jsx("button", {
								className: "log-clear",
								onClick: ce,
								disabled: !i.length,
								children: "Clear"
							})
						]
					})]
				}),
				l && /* @__PURE__ */ v.jsxs("div", {
					className: "log-matches",
					children: [/* @__PURE__ */ v.jsxs("label", {
						className: "wrap-control",
						children: [/* @__PURE__ */ v.jsx("input", {
							type: "checkbox",
							checked: f,
							onChange: (e) => p(e.target.checked)
						}), "Show 2 lines before and after"]
					}), /* @__PURE__ */ v.jsxs("div", {
						className: "log-match-controls",
						children: [
							/* @__PURE__ */ v.jsx("span", { children: P ? `${N + 1} of ${pe.length} · Line ${P.number}` : `${pe.length} matching ${pe.length === 1 ? "line" : "lines"}` }),
							/* @__PURE__ */ v.jsx("span", {
								className: "sr-only",
								"aria-live": "polite",
								children: P && `Selected log line ${P.number}`
							}),
							/* @__PURE__ */ v.jsx("button", {
								"aria-label": "Previous match",
								title: "Previous match (Shift + Enter)",
								disabled: !pe.length,
								onClick: () => _e(-1),
								children: /* @__PURE__ */ v.jsx(A, { name: "back" })
							}),
							/* @__PURE__ */ v.jsx("button", {
								"aria-label": "Next match",
								title: "Next match (Enter)",
								disabled: !pe.length,
								onClick: () => _e(1),
								children: /* @__PURE__ */ v.jsx(A, { name: "arrow" })
							})
						]
					})]
				}),
				/* @__PURE__ */ v.jsx("div", {
					ref: oe,
					className: `log-viewport ${C ? "log-wrap" : ""}`,
					tabIndex: 0,
					"aria-label": "Log output",
					onScroll: () => {
						let e = oe.current;
						e && g && !y && e.scrollHeight - e.scrollTop - e.clientHeight > 40 && _(!1);
					},
					children: fe.length ? /* @__PURE__ */ v.jsxs("div", {
						className: "log-content",
						children: [/* @__PURE__ */ v.jsx("pre", {
							className: "log-numbers",
							"aria-hidden": "true",
							children: he
						}), /* @__PURE__ */ v.jsx("pre", {
							className: "log-text",
							"data-testid": "log-text",
							children: me
						})]
					}) : /* @__PURE__ */ v.jsx("div", {
						className: "log-empty",
						children: l ? /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
							/* @__PURE__ */ v.jsx(A, { name: "search" }),
							/* @__PURE__ */ v.jsx("strong", { children: "No matching log lines" }),
							/* @__PURE__ */ v.jsx("span", { children: y ? "Try another search in this frozen snapshot." : "Try another search. New lines continue to arrive." })
						] }) : /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
							/* @__PURE__ */ v.jsx(A, { name: "terminal" }),
							/* @__PURE__ */ v.jsx("strong", { children: T === "connecting" ? "Opening the log stream…" : T === "live" ? "Waiting for log output" : "No log lines to display" }),
							/* @__PURE__ */ v.jsx("span", { children: T === "live" ? "New lines will appear here as the driver writes them." : "Use Reconnect to request available driver logs." })
						] })
					})
				}),
				/* @__PURE__ */ v.jsxs("div", {
					className: "log-footer",
					children: [/* @__PURE__ */ v.jsxs("span", { children: [
						l ? `${pe.length.toLocaleString()} matching` : `${fe.length.toLocaleString()} visible`,
						l && f && ` + ${(fe.length - pe.length).toLocaleString()} context`,
						" ",
						"/ ",
						de.length.toLocaleString(),
						" ",
						y ? "snapshot" : "buffered",
						" lines",
						ue > 0 ? ` · ${ue.toLocaleString()} older lines discarded` : ""
					] }), /* @__PURE__ */ v.jsxs("span", { children: [
						y ? "Reading view frozen" : g ? "Following output" : "Auto-scroll paused",
						" ",
						"· Buffer limit ",
						1e4.toLocaleString()
					] })]
				})
			]
		}),
		/* @__PURE__ */ v.jsx("p", {
			className: "log-help",
			children: "Press Enter or Shift + Enter in search to jump to the next or previous matching line. Copy visible and Prepare excerpt include any surrounding lines shown in the reading view. Download live buffer includes all currently buffered lines, including lines hidden by search, and uses the application ID in its filename. Prepare excerpt lets you review and mask a bounded selection locally. Changing the tail limit, reconnecting or clearing starts a fresh buffer and ends a frozen reading view."
		}),
		x !== null && /* @__PURE__ */ v.jsx(re, {
			text: x,
			onClose: () => S(null)
		})
	] });
}
// src/Runs.tsx
var ir = {
	q: "",
	from: "",
	to: ""
};
function B(e) {
	if (!e) return "—";
	let t = new Date(e);
	return Number.isNaN(t.getTime()) ? "—" : t.toISOString().slice(0, 19).replace("T", " ") + " UTC";
}
function ar(e) {
	return e.disappeared_at ? "No longer observed" : "Seen in latest collection";
}
function or(e) {
	return e?.endsWith("Z") ? e.slice(0, -1).replace("T", " ") + " UTC" : B(e);
}
function sr({ pinned: e, other: t, onClose: n }) {
	let [i, a] = r.useState(!1), o = [
		[
			"Last status",
			e.status,
			t.status
		],
		[
			"Pod observation",
			ar(e),
			ar(t)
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
			or(e.created_at),
			or(t.created_at)
		],
		[
			"First seen",
			or(e.first_seen),
			or(t.first_seen)
		],
		[
			"Last seen",
			or(e.last_seen),
			or(t.last_seen)
		],
		[
			"No longer observed since",
			or(e.disappeared_at),
			or(t.disappeared_at)
		]
	], s = o.filter(([, e, t]) => e !== t);
	return /* @__PURE__ */ v.jsxs(ne, {
		title: "Compare recorded runs",
		className: "runs-comparison",
		onClose: n,
		children: [
			/* @__PURE__ */ v.jsxs("p", {
				className: "muted",
				children: [
					"Recorded snapshots in ",
					/* @__PURE__ */ v.jsx("strong", { children: e.namespace }),
					". Observation times reflect collector checks. They do not measure execution time."
				]
			}),
			/* @__PURE__ */ v.jsxs("div", {
				className: "runs-differences",
				children: [/* @__PURE__ */ v.jsxs("strong", { children: [
					s.length,
					" of ",
					o.length,
					" fields differ"
				] }), /* @__PURE__ */ v.jsxs("label", { children: [/* @__PURE__ */ v.jsx("input", {
					type: "checkbox",
					checked: i,
					onChange: (e) => a(e.target.checked)
				}), "Differences only"] })]
			}),
			/* @__PURE__ */ v.jsxs("table", { children: [
				/* @__PURE__ */ v.jsx("caption", {
					className: "sr-only",
					children: "Recorded driver metadata"
				}),
				/* @__PURE__ */ v.jsx("thead", { children: /* @__PURE__ */ v.jsxs("tr", { children: [/* @__PURE__ */ v.jsx("th", {
					scope: "col",
					children: "Run"
				}), [e, t].map((e, t) => /* @__PURE__ */ v.jsxs("th", {
					scope: "col",
					children: [
						/* @__PURE__ */ v.jsx("span", { children: t ? "Selected" : "Pinned" }),
						e.name,
						/* @__PURE__ */ v.jsx("small", {
							className: "mono",
							children: e.uid
						})
					]
				}, e.uid))] }) }),
				/* @__PURE__ */ v.jsx("tbody", { children: (i ? s : o).map(([e, t, n]) => /* @__PURE__ */ v.jsxs("tr", {
					className: t === n ? void 0 : "runs-different",
					children: [
						/* @__PURE__ */ v.jsxs("th", {
							scope: "row",
							children: [e, t !== n && /* @__PURE__ */ v.jsx("span", {
								className: "sr-only",
								children: " (different)"
							})]
						}),
						/* @__PURE__ */ v.jsx("td", { children: t || "—" }),
						/* @__PURE__ */ v.jsx("td", { children: n || "—" })
					]
				}, e)) })
			] })
		]
	});
}
function cr({ config: e, transport: t, namespaceEditable: n, onNamespaceChange: i }) {
	let [a, o] = r.useState(e.namespace), [s, l] = r.useState(""), [u, f] = r.useState("all"), [p, m] = r.useState(ir), [h, g] = r.useState(ir), _ = p.from && p.to && p.from > p.to, y = p.q.trim() !== h.q || p.from !== h.from || p.to !== h.to, [b, x] = r.useState([]), [S, C] = r.useState(null), [w, T] = r.useState(!1), [E, D] = r.useState(null), [O, ee] = r.useState(), [k, te] = r.useState(null), [j, re] = r.useState(null), [ie, ae] = r.useState(null), [M, oe] = r.useState(null), se = r.useRef(null), ce = !!(e.runsEnabled && t.listRuns), le = r.useCallback(async (n) => {
		n && se.current || (se.current?.abort(), se.current = new AbortController());
		let r = se.current;
		if (ce && t.listRuns) {
			T(!0), D(null), !n && t.runsConfig && t.runsConfig(r.signal).then((t) => {
				r.signal.aborted || oe(t.collection?.find((t) => t.namespace === e.namespace) ?? null);
			}).catch(() => {
				r.signal.aborted || oe(null);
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
				x((e) => {
					let t = new Map((n ? e : []).map((e) => [`${e.namespace}/${e.uid}`, e]));
					for (let e of i.items) t.set(`${e.namespace}/${e.uid}`, e);
					return [...t.values()];
				}), C(i.next_cursor);
			} catch (e) {
				r.signal.aborted || (D(d(e)), ee(n));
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
		ce
	]);
	return r.useEffect(() => {
		re(null);
	}, [e.namespace]), r.useEffect(() => (x([]), C(null), te(null), ae(null), o(e.namespace), le(), () => se.current?.abort()), [le, e.namespace]), ce ? /* @__PURE__ */ v.jsxs(v.Fragment, { children: [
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
				onClick: () => {
					re(null), le();
				},
				children: [/* @__PURE__ */ v.jsx(A, {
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
						children: [/* @__PURE__ */ v.jsx(A, { name: "layers" }), "Namespace"]
					}),
					/* @__PURE__ */ v.jsx("input", {
						id: "runs-namespace",
						value: a,
						onChange: (e) => o(e.target.value),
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
		M?.namespace === e.namespace && !M.fresh && /* @__PURE__ */ v.jsxs("div", {
			className: "notice notice-warning",
			role: "status",
			children: [/* @__PURE__ */ v.jsx(A, { name: "alert" }), /* @__PURE__ */ v.jsxs("span", { children: [
				/* @__PURE__ */ v.jsxs("strong", { children: [
					"Collection for ",
					M.namespace,
					" is stale."
				] }),
				" ",
				"Records may not reflect current pods. Last successful collection:",
				" ",
				M.last_success ? B(M.last_success) : "never",
				M.last_error && ` · last error: ${M.last_error.replace(/_/g, " ")}`,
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
								value: s,
								onChange: (e) => l(e.target.value),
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
								value: u,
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
								children: [/* @__PURE__ */ v.jsx(A, { name: "search" }), "Search"]
							}), /* @__PURE__ */ v.jsx("button", {
								type: "button",
								className: "button button-secondary",
								onClick: () => {
									m(ir), g(ir), l(""), f("all");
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
				j && /* @__PURE__ */ v.jsxs("div", {
					className: "runs-pinned",
					children: [/* @__PURE__ */ v.jsxs("div", {
						role: "status",
						children: [
							/* @__PURE__ */ v.jsxs("strong", { children: ["Pinned for comparison · ", j.name] }),
							/* @__PURE__ */ v.jsx("div", {
								className: "mono",
								children: j.uid
							}),
							"Choose another run. This snapshot stays pinned across filters until you refresh."
						]
					}), /* @__PURE__ */ v.jsx("button", {
						type: "button",
						className: "button button-secondary button-small",
						onClick: () => re(null),
						children: "Clear pin"
					})]
				}),
				E && /* @__PURE__ */ v.jsxs("div", {
					className: "notice notice-error",
					role: "alert",
					children: [/* @__PURE__ */ v.jsx("p", { children: E }), /* @__PURE__ */ v.jsx("button", {
						className: "button button-secondary",
						disabled: w,
						onClick: () => void le(O),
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
								/* @__PURE__ */ v.jsx("th", { children: "Compare" }),
								/* @__PURE__ */ v.jsx("th", { children: "Application" }),
								/* @__PURE__ */ v.jsx("th", { children: "Last status" }),
								/* @__PURE__ */ v.jsx("th", { children: "Pod observation" }),
								/* @__PURE__ */ v.jsx("th", { children: "First seen" }),
								/* @__PURE__ */ v.jsx("th", { children: "Last seen" })
							] }) }),
							/* @__PURE__ */ v.jsx("tbody", { children: b.map((t) => {
								let n = j && j.uid === t.uid && j.namespace === t.namespace, r = n ? "Unpin" : j ? "Compare" : "Pin";
								return /* @__PURE__ */ v.jsxs("tr", { children: [
									/* @__PURE__ */ v.jsx("td", {
										className: "runs-pin-cell",
										children: /* @__PURE__ */ v.jsx("button", {
											type: "button",
											className: `button button-small ${n ? "button-active" : "button-secondary"}`,
											"aria-label": `${r} ${t.name} (${t.uid})`,
											disabled: t.namespace !== e.namespace || !t.uid,
											onClick: () => {
												n ? re(null) : j ? ae(t) : re(t);
											},
											children: r
										})
									}),
									/* @__PURE__ */ v.jsxs("td", { children: [/* @__PURE__ */ v.jsx("button", {
										className: "application-name",
										onClick: () => te(t),
										children: t.name
									}), /* @__PURE__ */ v.jsx("div", {
										className: "application-meta mono",
										children: t.app_id || t.driver_pod
									})] }),
									/* @__PURE__ */ v.jsx("td", { children: /* @__PURE__ */ v.jsx(Se, { status: t.status }) }),
									/* @__PURE__ */ v.jsx("td", { children: ar(t) }),
									/* @__PURE__ */ v.jsx("td", { children: B(t.first_seen) }),
									/* @__PURE__ */ v.jsx("td", { children: B(t.last_seen) })
								] }, `${t.namespace}/${t.uid}`);
							}) })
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
						onClick: () => void le(S),
						children: w ? "Loading…" : "Load more"
					})]
				})
			]
		}),
		j && ie && /* @__PURE__ */ v.jsx(sr, {
			pinned: j,
			other: ie,
			onClose: () => ae(null)
		}),
		k && /* @__PURE__ */ v.jsxs(ne, {
			title: k.name,
			onClose: () => te(null),
			children: [
				/* @__PURE__ */ v.jsx("p", {
					className: "notice",
					children: "This is a recorded snapshot. A missing pod does not establish that its application failed."
				}),
				/* @__PURE__ */ v.jsx("dl", {
					className: "run-details",
					children: [
						["Run identity", k.uid],
						["Namespace", k.namespace],
						["Application ID", k.app_id],
						["Driver pod", k.driver_pod],
						["Last status", k.status],
						["Image", k.image],
						["Spark version", k.spark_version],
						["Created", B(k.created_at)],
						["First seen", B(k.first_seen)],
						["Last seen", B(k.last_seen)],
						["No longer observed since", B(k.disappeared_at)]
					].map(([e, t]) => /* @__PURE__ */ v.jsxs("div", { children: [/* @__PURE__ */ v.jsx("dt", { children: e }), /* @__PURE__ */ v.jsx("dd", { children: t || "—" })] }, e))
				}),
				!e.embedded && !k.disappeared_at && k.app_id && k.driver_pod && k.uid && /* @__PURE__ */ v.jsx("div", {
					className: "dialog-actions",
					children: /* @__PURE__ */ v.jsxs("a", {
						className: "button button-secondary",
						href: c(e, {
							namespace: k.namespace,
							app_id: k.app_id,
							driver_pod: k.driver_pod,
							driver_uid: k.uid
						}),
						children: ["Check live driver ", /* @__PURE__ */ v.jsx(A, { name: "arrow" })]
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
function lr({ config: e, transport: t, Submit: n, RunView: i, ConnectServers: s, Resources: c, namespaceEditable: d = e.namespaceEditable ?? !0 }) {
	let f = r.useMemo(() => t ?? function(e) {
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
				return m(await p(await fetch(t(`/webserver/api/apps/${encodeURIComponent(e.namespace ?? "")}/pods/${encodeURIComponent(e.driver_pod ?? "")}/diagnostics`), {
					signal: n,
					headers: l(e.driver_uid),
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
	}({ basePath: e.basePath }), [t, e.basePath]), [h, g] = r.useState({
		view: e.view,
		namespace: e.namespace,
		appId: e.appId,
		driverUid: e.driverUid
	});
	r.useEffect(() => {
		g({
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
	let _ = r.useRef(null), y = r.useRef(!1), b = r.useRef(void 0), [x, S] = r.useState();
	r.useEffect(() => {
		y.current && (y.current = !1, _.current?.querySelector("h1")?.focus());
	}, [h.view]);
	let C = {
		...e,
		...h
	};
	function w(t) {
		if (g((e) => ({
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
					href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(h.namespace)}`),
					children: [/* @__PURE__ */ v.jsx(te, {}), /* @__PURE__ */ v.jsxs("span", { children: ["spark", /* @__PURE__ */ v.jsx("span", {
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
						className: `sidebar-link ${["apps", "run"].includes(h.view) ? "sidebar-link-active" : ""}`,
						"aria-current": ["apps", "run"].includes(h.view) ? "page" : void 0,
						href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(h.namespace)}`),
						children: [/* @__PURE__ */ v.jsx(A, { name: "grid" }), "Applications"]
					}),
					e.runsEnabled && /* @__PURE__ */ v.jsxs("a", {
						className: `sidebar-link ${h.view === "runs" ? "sidebar-link-active" : ""}`,
						"aria-current": h.view === "runs" ? "page" : void 0,
						href: a(e.basePath, `/webserver/runs?namespace=${encodeURIComponent(h.namespace)}`),
						children: [/* @__PURE__ */ v.jsx(A, { name: "layers" }), "Recorded runs"]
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
						e.connectEnabled && s
					]].map(([t, n, r, i]) => i && /* @__PURE__ */ v.jsxs("a", {
						className: `sidebar-link ${h.view === t ? "sidebar-link-active" : ""}`,
						"aria-current": h.view === t ? "page" : void 0,
						href: a(e.basePath, `/webserver/${t}?namespace=${encodeURIComponent(h.namespace)}`),
						children: [/* @__PURE__ */ v.jsx(A, { name: r }), n]
					}, t)),
					h.view === "logs" && /* @__PURE__ */ v.jsxs("span", {
						className: "sidebar-link sidebar-link-active",
						"aria-current": "page",
						children: [/* @__PURE__ */ v.jsx(A, { name: "terminal" }), "Driver logs"]
					})
				] }),
				/* @__PURE__ */ v.jsxs("div", {
					className: "sidebar-footer",
					children: [/* @__PURE__ */ v.jsxs("span", {
						className: "sidebar-status",
						children: [/* @__PURE__ */ v.jsx(A, { name: "layers" }), "Kubernetes console"]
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
				ref: _,
				children: !e.embedded && h.view === "run" && i ? /* @__PURE__ */ v.jsx(i, {
					config: C,
					transport: f
				}, JSON.stringify(e.run)) : !e.embedded && h.view === "submit" && e.submissionEnabled && n ? /* @__PURE__ */ v.jsx(n, { config: C }) : !e.embedded && h.view === "connect" && e.connectEnabled && s ? /* @__PURE__ */ v.jsx(s, {
					config: C,
					onNamespaceChange: w
				}) : h.view === "runs" ? /* @__PURE__ */ v.jsx(cr, {
					config: C,
					transport: f,
					namespaceEditable: d,
					onNamespaceChange: w
				}) : h.view === "logs" ? /* @__PURE__ */ v.jsx(rr, {
					config: C,
					transport: f,
					onBack: function() {
						y.current = !0, S(b.current), g({
							view: "apps",
							namespace: h.namespace,
							appId: void 0,
							driverUid: void 0
						});
					}
				}) : /* @__PURE__ */ v.jsx(Te, {
					Resources: c,
					restoreLogsFor: x,
					onFocusRestored: () => S(void 0),
					config: C,
					transport: f,
					namespaceEditable: d,
					onOpenLogs: function(t) {
						y.current = !0, b.current = t.app_id, g({
							view: "logs",
							namespace: t.namespace || e.namespace,
							appId: t.app_id,
							driverUid: t.driver_uid ?? void 0
						});
					},
					onNamespaceChange: w
				})
			}), /* @__PURE__ */ v.jsxs("footer", {
				className: "console-footer",
				children: [/* @__PURE__ */ v.jsx("span", { children: "Spark on Kubernetes" }), /* @__PURE__ */ v.jsxs("a", {
					href: "https://hussein.awala.fr/spark-on-k8s/",
					target: "_blank",
					rel: "noopener noreferrer",
					children: ["Documentation", /* @__PURE__ */ v.jsx(A, { name: "external" })]
				})]
			})]
		})]
	});
}
// src/standalone.tsx
var ur = document.getElementById("spark-console-root"), dr = document.getElementById("spark-console-config");
if (ur && dr) {
	let e = JSON.parse(dr.textContent || "{}");
	er.createRoot(ur).render(/* @__PURE__ */ v.jsx(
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
			return /* @__PURE__ */ v.jsx(lr, { ...e });
		},
		{
			RunView: function({ config: e, transport: t }) {
				return !e.run || e.run.namespace !== e.namespace || e.embedded ? /* @__PURE__ */ v.jsx("p", {
					role: "alert",
					children: "This run link is incomplete."
				}) : /* @__PURE__ */ v.jsx(gt, {
					config: e,
					run: e.run,
					transport: t
				}, c(e, e.run));
			},
			ConnectServers: function(e) {
				let { config: t } = e;
				return !t.connectEnabled || t.embedded ? /* @__PURE__ */ v.jsx("p", {
					role: "status",
					children: "Spark Connect is unavailable."
				}) : /* @__PURE__ */ v.jsx(yn, { ...e }, JSON.stringify([t.basePath, t.namespace]));
			},
			Submit: function({ config: e }) {
				return e.embedded || !e.submissionEnabled ? null : /* @__PURE__ */ v.jsx(dn, { config: e }, JSON.stringify([
					e.basePath,
					e.namespace,
					e.namespaceEditable,
					e.namespaces
				]));
			},
			Resources: pt,
			config: e
		}
	));
}
