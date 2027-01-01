//
//  SafariWebExtensionHandler.swift
//  FetchmarkSafari Extension
//
//  Created by Adnan Khan on 01/01/27.
//

import SafariServices
import AppKit

class SafariWebExtensionHandler: NSObject, NSExtensionRequestHandling {

    func beginRequest(with context: NSExtensionContext) {
        let item = context.inputItems.first as? NSExtensionItem
        let message = item?.userInfo?[SFExtensionMessageKey] as? [String: Any]

        guard let requestID = message?["requestId"] as? String,
              requestID.utf8.count == 32, requestID.allSatisfy({ $0.isHexDigit }) else {
            context.completeRequest(returningItems: [], completionHandler: nil)
            return
        }
        guard let rawURL = message?["url"] as? String else {
            let app = Bundle.main.bundleURL.deletingLastPathComponent()
                .deletingLastPathComponent().deletingLastPathComponent()
            let launch = URL(string: "fetchmark://safari/\(requestID)")!
            NSWorkspace.shared.open([launch], withApplicationAt: app, configuration: .init()) { _, error in
                Self.reply(context, ["opened": error == nil])
            }
            return
        }
        guard let port = message?["port"] as? Int, (1...65535).contains(port),
              let token = message?["token"] as? String, !token.isEmpty,
              let url = URLComponents(string: rawURL),
              let scheme = url.scheme?.lowercased(), scheme == "http" || scheme == "https",
              let host = url.host, !host.isEmpty, url.user == nil, url.password == nil else {
            context.completeRequest(returningItems: [], completionHandler: nil)
            return
        }

        var request = URLRequest(url: URL(string: "http://127.0.0.1:\(port)/")!, timeoutInterval: 8)
        request.httpMethod = "POST"
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        request.httpBody = Data(rawURL.utf8)
        let session = URLSession(configuration: .ephemeral, delegate: LocalTransfer(), delegateQueue: nil)
        session.dataTask(with: request) { data, response, _ in
            guard (response as? HTTPURLResponse)?.statusCode == 200, let data,
                  let result = try? JSONDecoder().decode([String: String].self, from: data) else {
                context.completeRequest(returningItems: [], completionHandler: nil)
                return
            }
            Self.reply(context, result)
        }.resume()
        session.finishTasksAndInvalidate()
    }

    private static func reply(_ context: NSExtensionContext, _ message: [String: Any]) {
        let reply = NSExtensionItem()
        reply.userInfo = [SFExtensionMessageKey: message]
        context.completeRequest(returningItems: [reply], completionHandler: nil)
    }
}

// Never forward the link or authorization header to a redirected endpoint.
private final class LocalTransfer: NSObject, URLSessionTaskDelegate {
    func urlSession(_ session: URLSession, task: URLSessionTask,
                    willPerformHTTPRedirection response: HTTPURLResponse, newRequest request: URLRequest,
                    completionHandler: @escaping (URLRequest?) -> Void) {
        completionHandler(nil)
    }
}
