let slug = variable::get("service_slug");
file::write("tests/fixtures/openapi/previous.json", `{"openapi":"3.1.0","info":{"title":"${slug}","version":"0.1.0"},"paths":{}}`);
